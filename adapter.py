"""
MAX messenger platform adapter for Hermes Agent.

MAX (https://max.ru) — российский мессенджер от VK Group с Bot API,
аналогичным Telegram Bot API. Использует Webhook для доставки событий.

Архитектура:
  1. Hermes запускает локальный asyncio HTTP-сервер на MAX_WEBHOOK_HOST:MAX_WEBHOOK_PORT
  2. MAX POST-ит события на публичный HTTPS URL → reverse proxy (nginx/Caddy)
     → localhost:PORT
  3. Hermes обрабатывает события, вызывает AIAgent, отправляет ответ через MAX API

Требования:
  - httpx (уже есть в зависимостях Hermes)
  - Публичный HTTPS URL (reverse proxy с доверенным сертификатом)
  - Зарегистрированный бот на платформе MAX для партнёров
"""

import asyncio
import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone
from urllib.parse import urlparse
from typing import Any, Dict, List, Optional, Tuple

try:
    import httpx

    HTTPX_AVAILABLE = True
except ImportError:
    HTTPX_AVAILABLE = False
    httpx = None  # type: ignore[assignment]

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

DEFAULT_API_BASE = "https://platform-api.max.ru"
DEFAULT_WEBHOOK_HOST = "127.0.0.1"
DEFAULT_WEBHOOK_PORT = 8790
DEFAULT_WEBHOOK_PATH = "/max/webhook"
MAX_MESSAGE_LENGTH = 4000  # MAX API limit: 4000 chars per message
DEDUP_WINDOW_SECONDS = 300
DEDUP_MAX_SIZE = 2000

# Mapping from MAX update_type to internal MessageType
_UPDATE_TYPE_MAP = {
    "message_created": MessageType.TEXT,
    "message_edited": MessageType.TEXT,
    "message_callback": MessageType.TEXT,
    "bot_started": MessageType.COMMAND,
    "bot_added": MessageType.COMMAND,
    "bot_stopped": MessageType.COMMAND,
    "bot_removed": MessageType.COMMAND,
}


# ---------------------------------------------------------------------------
# Utility helpers
# ---------------------------------------------------------------------------


def _normalize_message_id(raw: Any) -> str:
    """Extract a string message_id from various MAX API shapes.

    MAX can deliver message_id as:
      - a top-level string field inside the Update
      - a nested integer inside message.message_id
      - missing entirely
    """
    if isinstance(raw, str):
        return raw
    if isinstance(raw, (int, float)):
        return str(int(raw))
    if isinstance(raw, dict):
        mid = raw.get("message_id")
        if mid is not None:
            return str(mid)
    return ""


def _extract_text(payload: Dict[str, Any]) -> str:
    """Extract text from a MAX Update payload.

    text can be:
      - payload.text (string)
      - payload.message.text (string inside nested message object)
    """
    text = payload.get("text")
    if isinstance(text, str):
        return text
    message = payload.get("message")
    if isinstance(message, dict):
        text = message.get("text")
        if isinstance(text, str):
            return text
    return ""


def _extract_attachments(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Extract attachments from a MAX Update or message payload."""
    # Direct attachments on the update
    attachments = payload.get("attachments")
    if isinstance(attachments, list):
        return attachments
    # Attachments inside nested message object
    message = payload.get("message")
    if isinstance(message, dict):
        attachments = message.get("attachments")
        if isinstance(attachments, list):
            return attachments
    return []


def _determine_message_type(
    update_type: str, payload: Dict[str, Any]
) -> MessageType:
    """Determine MessageType from update_type and payload content."""
    # Check explicit mapping first
    explicit = _UPDATE_TYPE_MAP.get(update_type)
    if explicit is not None and explicit != MessageType.TEXT:
        return explicit

    # For message_created / message_edited, look at attachments
    attachments = _extract_attachments(payload)
    if attachments:
        for att in attachments:
            att_type = (att.get("type") or "").lower()
            if att_type in ("image", "photo"):
                return MessageType.PHOTO
            if att_type in ("video",):
                return MessageType.VIDEO
            if att_type in ("audio", "voice"):
                return MessageType.VOICE
            if att_type in ("file", "document"):
                return MessageType.DOCUMENT

    # Check for location
    if payload.get("location"):
        return MessageType.LOCATION

    return MessageType.TEXT


# ---------------------------------------------------------------------------
# Module-level check functions (required by plugin system)
# ---------------------------------------------------------------------------


def check_requirements() -> bool:
    """Check if MAX adapter dependencies and configuration are available."""
    if not HTTPX_AVAILABLE:
        return False
    token = os.getenv("MAX_BOT_TOKEN", "").strip()
    webhook_url = os.getenv("MAX_WEBHOOK_URL", "").strip()
    return bool(token) and bool(webhook_url)


def validate_config(config) -> bool:
    """Validate that the MAX platform config has required fields."""
    extra = getattr(config, "extra", {}) or {}
    token = extra.get("token") or os.getenv("MAX_BOT_TOKEN", "")
    webhook_url = extra.get("webhook_url") or os.getenv("MAX_WEBHOOK_URL", "")
    return bool(token) and bool(webhook_url)


def is_connected(config) -> bool:
    """Check whether MAX is configured (env or config.yaml)."""
    return validate_config(config)


# ---------------------------------------------------------------------------
# HTTP request parser (stdlib only — no aiohttp dependency)
# ---------------------------------------------------------------------------


class _HttpRequest:
    """Minimal HTTP request parsed from raw bytes."""

    __slots__ = ("method", "path", "headers", "body")

    def __init__(
        self,
        method: str,
        path: str,
        headers: Dict[str, str],
        body: bytes,
    ):
        self.method = method
        self.path = path
        self.headers = headers
        self.body = body


def _parse_http_request(data: bytes) -> Optional["_HttpRequest"]:
    """Parse raw HTTP request bytes into _HttpRequest.

    Handles only the subset of HTTP/1.1 needed for webhook processing:
    method, path, headers, and body.
    """
    try:
        parts = data.split(b"\r\n\r\n", 1)
        header_block = parts[0]
        body = parts[1] if len(parts) > 1 else b""
    except (ValueError, IndexError):
        return None

    try:
        header_text = header_block.decode("utf-8", errors="replace")
    except Exception:
        return None

    header_lines = header_text.split("\r\n")
    if not header_lines:
        return None

    # Parse request line
    request_line = header_lines[0].split(" ")
    if len(request_line) < 2:
        return None
    method = request_line[0].upper()
    path = request_line[1]

    # Parse headers
    headers: Dict[str, str] = {}
    for line in header_lines[1:]:
        if ":" in line:
            key, _, value = line.partition(":")
            headers[key.strip().lower()] = value.strip()

    return _HttpRequest(method=method, path=path, headers=headers, body=body)


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class MaxAdapter(BasePlatformAdapter):
    """MAX messenger platform adapter.

    Получает события от MAX через Webhook, отправляет ответы через Bot API.

    Configuration in config.yaml::

        platforms:
          max:
            enabled: true
            extra:
              token: "AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw"
              webhook_url: "https://your-domain.com/max/webhook"
              webhook_secret: "optional-secret"
              webhook_port: 8790
              webhook_host: "127.0.0.1"
              api_base_url: "https://platform-api.max.ru"

    Environment variables (env wins over config.yaml extra):
      - MAX_BOT_TOKEN (required)
      - MAX_WEBHOOK_URL (required)
      - MAX_WEBHOOK_SECRET
      - MAX_WEBHOOK_PORT (default: 8790)
      - MAX_WEBHOOK_HOST (default: 127.0.0.1)
      - MAX_API_BASE_URL (default: https://platform-api.max.ru)
      - MAX_ALLOWED_USERS
      - MAX_ALLOW_ALL_USERS
      - MAX_HOME_CHANNEL
    """

    MAX_MESSAGE_LENGTH = MAX_MESSAGE_LENGTH

    def __init__(self, config: PlatformConfig):
        platform = Platform("max")
        super().__init__(config=config, platform=platform)

        extra = config.extra or {}

        # Required
        self._token: str = extra.get("token") or os.getenv("MAX_BOT_TOKEN", "")
        self._webhook_url: str = extra.get("webhook_url") or os.getenv(
            "MAX_WEBHOOK_URL", ""
        )

        # Optional
        self._webhook_secret: str = (
            extra.get("webhook_secret") or os.getenv("MAX_WEBHOOK_SECRET", "")
        )
        self._webhook_port: int = int(
            extra.get("webhook_port") or os.getenv("MAX_WEBHOOK_PORT",
            str(DEFAULT_WEBHOOK_PORT))
        )
        self._webhook_host: str = (
            extra.get("webhook_host")
            or os.getenv("MAX_WEBHOOK_HOST", DEFAULT_WEBHOOK_HOST)
        )
        self._api_base_url: str = (
            extra.get("api_base_url")
            or os.getenv("MAX_API_BASE_URL", DEFAULT_API_BASE)
        ).rstrip("/")

        # Runtime state
        self._http_client: Optional["httpx.AsyncClient"] = None
        self._server: Optional[asyncio.AbstractServer] = None
        self._server_task: Optional[asyncio.Task] = None
        self._seen_messages: Dict[str, float] = {}

        # Bot identity (populated on connect)
        self._bot_user_id: Optional[str] = None
        self._bot_username: Optional[str] = None

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    async def connect(self) -> bool:
        """Connect to MAX: verify token, start webhook server, register webhook."""
        if not HTTPX_AVAILABLE:
            logger.warning(
                "[%s] httpx not installed. Run: pip install httpx", self.name
            )
            return False
        if not self._token:
            logger.warning("[%s] MAX_BOT_TOKEN not configured", self.name)
            return False
        if not self._webhook_url:
            logger.warning("[%s] MAX_WEBHOOK_URL not configured", self.name)
            return False

        try:
            # Create shared HTTP client
            self._http_client = httpx.AsyncClient(
                timeout=httpx.Timeout(connect=15.0, read=30.0, write=15.0, pool=15.0),
                headers={"Authorization": self._token},
            )

            # Verify token and get bot info
            bot_info = await self._get_bot_info()
            if not bot_info:
                logger.error("[%s] Failed to verify bot token", self.name)
                await self._http_client.aclose()
                self._http_client = None
                return False

            self._bot_user_id = str(bot_info.get("user_id", ""))
            self._bot_username = bot_info.get("username") or bot_info.get(
                "first_name", ""
            )
            logger.info(
                "[%s] Bot verified: @%s (id=%s)",
                self.name,
                self._bot_username,
                self._bot_user_id,
            )

            # Start local HTTP server for webhook
            self._server = await asyncio.start_server(
                self._handle_http_request,
                host=self._webhook_host,
                port=self._webhook_port,
            )
            logger.info(
                "[%s] Webhook server listening on %s:%d",
                self.name,
                self._webhook_host,
                self._webhook_port,
            )

            # Register webhook with MAX
            await self._register_webhook()

            self._mark_connected()
            logger.info(
                "[%s] Connected — webhook: %s", self.name, self._webhook_url
            )
            return True

        except OSError as e:
            logger.error(
                "[%s] Failed to start webhook server on %s:%d: %s",
                self.name,
                self._webhook_host,
                self._webhook_port,
                e,
            )
            self._set_fatal_error(
                "max_webhook_bind",
                f"Cannot bind to {self._webhook_host}:{self._webhook_port}: {e}",
                retryable=True,
            )
            return False
        except Exception as e:
            logger.error("[%s] Failed to connect: %s", self.name, e)
            if self._http_client:
                await self._http_client.aclose()
                self._http_client = None
            return False

    async def disconnect(self) -> None:
        """Disconnect from MAX: unregister webhook, stop server."""
        self._running = False

        # Unregister webhook
        if self._http_client:
            try:
                await self._delete_webhook()
            except Exception as e:
                logger.debug("[%s] Error deleting webhook: %s", self.name, e)

        # Stop HTTP server
        if self._server:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception as e:
                logger.debug("[%s] Error closing webhook server: %s", self.name, e)
            self._server = None

        # Close HTTP client
        if self._http_client:
            await self._http_client.aclose()
            self._http_client = None

        self._seen_messages.clear()
        self._mark_disconnected()
        logger.info("[%s] Disconnected", self.name)

    # ------------------------------------------------------------------
    # HTTP server — webhook receiver
    # ------------------------------------------------------------------

    async def _handle_http_request(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        """Handle an incoming HTTP request (webhook event from MAX)."""
        try:
            # Read request with timeout
            raw = await asyncio.wait_for(reader.read(65536), timeout=10.0)
        except asyncio.TimeoutError:
            writer.close()
            return
        except Exception:
            writer.close()
            return

        request = _parse_http_request(raw)
        if request is None:
            await self._send_http_response(writer, 400, b"Bad Request")
            return

        # Only accept POST to webhook path
        if request.method != "POST":
            await self._send_http_response(writer, 405, b"Method Not Allowed")
            return

        parsed_url = urlparse(request.path)
        if parsed_url.path.rstrip("/") != DEFAULT_WEBHOOK_PATH.rstrip("/"):
            await self._send_http_response(writer, 404, b"Not Found")
            return

        # Verify webhook secret if configured
        if self._webhook_secret:
            secret_header = request.headers.get("x-max-bot-api-secret", "")
            if secret_header != self._webhook_secret:
                logger.warning(
                    "[%s] Webhook secret mismatch (got %r, expected %r)",
                    self.name,
                    secret_header[:8] + "..." if len(secret_header) > 8 else secret_header,
                    self._webhook_secret[:8] + "...",
                )
                await self._send_http_response(writer, 403, b"Forbidden")
                return

        # Parse JSON body
        try:
            body_text = request.body.decode("utf-8")
            payload = json.loads(body_text)
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            logger.warning("[%s] Invalid JSON in webhook: %s", self.name, e)
            await self._send_http_response(writer, 400, b"Bad Request")
            return

        # Acknowledge immediately
        await self._send_http_response(writer, 200, b"OK")

        # Process event asynchronously
        try:
            await self._process_webhook_event(payload)
        except Exception as e:
            logger.error(
                "[%s] Error processing webhook event: %s", self.name, e
            )

    @staticmethod
    async def _send_http_response(
        writer: asyncio.StreamWriter,
        status: int,
        body: bytes,
    ) -> None:
        """Send a minimal HTTP response."""
        status_text = {200: "OK", 400: "Bad Request", 403: "Forbidden",
                       404: "Not Found", 405: "Method Not Allowed"}.get(
            status, "Unknown"
        )
        response = (
            f"HTTP/1.1 {status} {status_text}\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: close\r\n"
            f"\r\n"
        ).encode("ascii") + body
        try:
            writer.write(response)
            await writer.drain()
        except Exception:
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    # ------------------------------------------------------------------
    # Webhook event processing
    # ------------------------------------------------------------------

    async def _process_webhook_event(self, payload: Dict[str, Any]) -> None:
        """Process a webhook event payload from MAX."""
        update_type = payload.get("update_type", "")
        logger.info("[%s] Webhook event: type=%s", self.name, update_type)

        # Only process message events
        if update_type not in (
            "message_created",
            "message_edited",
            "message_callback",
            "bot_started",
        ):
            return

        # Extract message data from real MAX API structure:
        #   payload.message.sender / recipient / body
        msg_data = payload.get("message") or {}
        sender = msg_data.get("sender") or {}
        recipient = msg_data.get("recipient") or {}
        body = msg_data.get("body") or {}

        # Deduplicate
        msg_id = body.get("mid") or ""
        if msg_id and self._is_duplicate(msg_id):
            return

        # Skip own messages
        sender_id = str(sender.get("user_id", ""))
        if sender_id == self._bot_user_id:
            return

        # Chat context
        chat_id = str(recipient.get("chat_id", ""))
        if not chat_id:
            # Fallback: use sender_id for DMs
            chat_id = sender_id
        if not chat_id:
            return

        # User identity
        user_name = sender.get("name") or sender.get("first_name") or sender_id

        # Extract text
        text = body.get("text") or ""
        user_locale = payload.get("user_locale", "")

        # Handle callback (button press)
        if update_type == "message_callback":
            callback_data = body.get("callback_data") or body.get("data") or ""
            if callback_data:
                text = callback_data

        if not text and update_type != "message_callback":
            # Voice/attachment: log payload for inspection
            logger.info("[%s] Non-text message: body=%s", self.name, str(body)[:300])
            return

        # Determine message type
        msg_type = MessageType.TEXT

        # Build source — use sender_id as chat_id for DM replies
        source = self.build_source(
            chat_id=sender_id,
            chat_name=user_name,
            chat_type="dm",
            user_id=sender_id,
            user_name=user_name,
        )

        # Parse timestamp (MAX uses milliseconds)
        ts = payload.get("timestamp") or msg_data.get("timestamp")
        try:
            timestamp = (
                datetime.fromtimestamp(int(ts) / 1000.0, tz=timezone.utc)
                if ts
                else datetime.now(tz=timezone.utc)
            )
        except (ValueError, OSError, TypeError):
            timestamp = datetime.now(tz=timezone.utc)

        message_event = MessageEvent(
            text=text,
            message_type=msg_type,
            source=source,
            message_id=msg_id or uuid.uuid4().hex,
            raw_message=payload,
            timestamp=timestamp,
        )

        logger.info(
            "[%s] Message from %s (id=%s) in chat %s: %s",
            self.name,
            user_name,
            sender_id,
            chat_id,
            text[:80],
        )
        await self.handle_message(message_event)

    # ------------------------------------------------------------------
    # Deduplication
    # ------------------------------------------------------------------

    def _is_duplicate(self, msg_id: str) -> bool:
        """Return True if this message ID was already seen within the dedup window."""
        if not msg_id:
            return False
        now = time.time()
        # Periodic cleanup
        if len(self._seen_messages) > DEDUP_MAX_SIZE:
            cutoff = now - DEDUP_WINDOW_SECONDS
            self._seen_messages = {
                k: v for k, v in self._seen_messages.items() if v > cutoff
            }
        if msg_id in self._seen_messages:
            return True
        self._seen_messages[msg_id] = now
        return False

    # ------------------------------------------------------------------
    # Outbound messaging
    # ------------------------------------------------------------------

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send a text message via MAX API.

        POST /messages?chat_id={chat_id} (or ?user_id={chat_id} for DMs)
        """
        if not self._http_client:
            return SendResult(success=False, error="HTTP client not initialized")

        # Build URL — use chat_id as user_id for DMs
        url = f"{self._api_base_url}/messages"
        params: Dict[str, str] = {}

        # Determine if this is a user_id or chat_id based on the value.
        # MAX requires either user_id or chat_id query parameter.
        # In practice, DMs use user_id, group chats use chat_id.
        # We pass both as a fallback: MAX API will use the appropriate one.
        metadata = metadata or {}
        if metadata.get("is_group"):
            params["chat_id"] = chat_id
        else:
            # Try user_id first for DMs; the API ignores irrelevant params
            params["user_id"] = chat_id

        body: Dict[str, Any] = {
            "text": content[:MAX_MESSAGE_LENGTH],
            "format": "markdown",
        }

        if reply_to:
            body["link"] = {"type": "reply", "mid": reply_to}

        # Respect notify flag from metadata
        if "notify" in metadata:
            body["notify"] = bool(metadata["notify"])

        if len(content) > MAX_MESSAGE_LENGTH:
            logger.warning(
                "[%s] Message truncated from %d to %d chars (MAX limit)",
                self.name,
                len(content),
                MAX_MESSAGE_LENGTH,
            )

        try:
            resp = await self._http_client.post(
                url,
                params=params,
                json=body,
                timeout=httpx.Timeout(connect=15.0, read=30.0, write=15.0, pool=15.0),
            )
            if resp.status_code < 300:
                try:
                    data = resp.json()
                    msg_obj = data.get("message", {})
                    returned_id = str(msg_obj.get("message_id", uuid.uuid4().hex[:12]))
                except Exception:
                    returned_id = uuid.uuid4().hex[:12]
                return SendResult(success=True, message_id=returned_id)

            error_text = resp.text[:300]
            logger.warning(
                "[%s] Send failed HTTP %d: %s",
                self.name,
                resp.status_code,
                error_text,
            )
            # Try without markdown on formatting errors
            if resp.status_code in (400, 422) and body.get("format") == "markdown":
                logger.info("[%s] Retrying without markdown formatting", self.name)
                body.pop("format", None)
                resp2 = await self._http_client.post(
                    url, params=params, json=body,
                    timeout=httpx.Timeout(connect=15.0, read=30.0, write=15.0, pool=15.0),
                )
                if resp2.status_code < 300:
                    try:
                        data2 = resp2.json()
                        msg_obj2 = data2.get("message", {})
                        returned_id = str(
                            msg_obj2.get("message_id", uuid.uuid4().hex[:12])
                        )
                    except Exception:
                        returned_id = uuid.uuid4().hex[:12]
                    return SendResult(success=True, message_id=returned_id)
                error_text = resp2.text[:300]

            return SendResult(
                success=False,
                error=f"HTTP {resp.status_code}: {error_text}",
            )

        except httpx.TimeoutException:
            return SendResult(success=False, error="Timeout sending to MAX API")
        except Exception as e:
            logger.error("[%s] Send error: %s", self.name, e)
            return SendResult(success=False, error=str(e))

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        """MAX API does not support typing indicators."""
        pass

    async def send_image(
        self,
        chat_id: str,
        image_url: str,
        caption: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send an image via MAX API as an attachment.

        MAX supports images as attachments with type 'image' in the message body.
        """
        if not self._http_client:
            return SendResult(success=False, error="HTTP client not initialized")

        url = f"{self._api_base_url}/messages"
        params: Dict[str, str] = {"user_id": chat_id}

        body: Dict[str, Any] = {
            "attachments": [
                {
                    "type": "image",
                    "payload": {"url": image_url},
                }
            ],
        }
        if caption:
            body["text"] = caption[:MAX_MESSAGE_LENGTH]

        try:
            resp = await self._http_client.post(
                url,
                params=params,
                json=body,
                timeout=httpx.Timeout(connect=15.0, read=30.0, write=15.0, pool=15.0),
            )
            if resp.status_code < 300:
                try:
                    data = resp.json()
                    msg_obj = data.get("message", {})
                    msg_id = str(msg_obj.get("message_id", uuid.uuid4().hex[:12]))
                except Exception:
                    msg_id = uuid.uuid4().hex[:12]
                return SendResult(success=True, message_id=msg_id)

            error_text = resp.text[:300]
            logger.warning(
                "[%s] Image send failed HTTP %d: %s",
                self.name,
                resp.status_code,
                error_text,
            )
            return SendResult(
                success=False,
                error=f"HTTP {resp.status_code}: {error_text}",
            )
        except Exception as e:
            logger.error("[%s] Image send error: %s", self.name, e)
            return SendResult(success=False, error=str(e))

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        """Return basic info about a chat.

        MAX API doesn't have a dedicated getChat endpoint,
        so we return constructed info from what we know.
        """
        return {"name": chat_id, "type": "dm"}

    # ------------------------------------------------------------------
    # MAX API helpers
    # ------------------------------------------------------------------

    async def _get_bot_info(self) -> Optional[Dict[str, Any]]:
        """GET /me — verify token and get bot identity."""
        if not self._http_client:
            return None
        try:
            resp = await self._http_client.get(
                f"{self._api_base_url}/me",
                timeout=httpx.Timeout(connect=15.0, read=15.0, write=15.0, pool=15.0),
            )
            if resp.status_code == 200:
                return resp.json()
            logger.warning(
                "[%s] GET /me returned %d: %s",
                self.name,
                resp.status_code,
                resp.text[:200],
            )
            return None
        except Exception as e:
            logger.error("[%s] GET /me failed: %s", self.name, e)
            return None

    async def _register_webhook(self) -> bool:
        """POST /subscriptions — register webhook URL with MAX."""
        if not self._http_client or not self._webhook_url:
            return False

        body: Dict[str, Any] = {
            "url": self._webhook_url,
            "update_types": [
                "message_created",
                "message_edited",
                "message_callback",
                "bot_started",
                "bot_added",
            ],
        }
        if self._webhook_secret:
            body["secret"] = self._webhook_secret

        try:
            resp = await self._http_client.post(
                f"{self._api_base_url}/subscriptions",
                json=body,
                timeout=httpx.Timeout(connect=15.0, read=15.0, write=15.0, pool=15.0),
            )
            if resp.status_code < 300:
                logger.info("[%s] Webhook registered: %s", self.name, self._webhook_url)
                return True
            logger.warning(
                "[%s] Webhook registration failed HTTP %d: %s",
                self.name,
                resp.status_code,
                resp.text[:300],
            )
            return False
        except Exception as e:
            logger.error("[%s] Webhook registration error: %s", self.name, e)
            return False

    async def _delete_webhook(self) -> None:
        """DELETE /subscriptions — remove webhook registration."""
        if not self._http_client:
            return
        try:
            resp = await self._http_client.delete(
                f"{self._api_base_url}/subscriptions",
                timeout=httpx.Timeout(connect=15.0, read=15.0, write=15.0, pool=15.0),
            )
            if resp.status_code < 300:
                logger.info("[%s] Webhook deleted", self.name)
        except Exception as e:
            logger.debug("[%s] Webhook deletion error: %s", self.name, e)


# ---------------------------------------------------------------------------
# Plugin registration hooks
# ---------------------------------------------------------------------------


def _env_enablement() -> Optional[dict]:
    """Seed PlatformConfig.extra from env vars during gateway config load.

    Called by the platform registry BEFORE adapter construction, so
    ``hermes gateway status`` reflects env-only configuration.
    """
    token = os.getenv("MAX_BOT_TOKEN", "").strip()
    webhook_url = os.getenv("MAX_WEBHOOK_URL", "").strip()
    if not token or not webhook_url:
        return None

    seed: dict = {
        "token": token,
        "webhook_url": webhook_url,
    }

    secret = os.getenv("MAX_WEBHOOK_SECRET", "").strip()
    if secret:
        seed["webhook_secret"] = secret

    port = os.getenv("MAX_WEBHOOK_PORT", "").strip()
    if port:
        seed["webhook_port"] = int(port)

    host = os.getenv("MAX_WEBHOOK_HOST", "").strip()
    if host:
        seed["webhook_host"] = host

    api_base = os.getenv("MAX_API_BASE_URL", "").strip()
    if api_base:
        seed["api_base_url"] = api_base

    home = os.getenv("MAX_HOME_CHANNEL", "").strip()
    if home:
        seed["home_channel"] = {"chat_id": home, "name": f"MAX {home}"}

    return seed


async def _standalone_send(
    pconfig,
    chat_id: str,
    message: str,
    *,
    thread_id: Optional[str] = None,
    media_files: Optional[List[str]] = None,
    force_document: bool = False,
) -> Dict[str, Any]:
    """Out-of-process send for cron jobs and send_message_tool fallback.

    Called when the adapter is not running (e.g., cron job delivery outside
    the gateway process).  Creates a one-shot httpx client.
    """
    if not HTTPX_AVAILABLE:
        return {"success": False, "error": "httpx not installed"}

    extra = getattr(pconfig, "extra", {}) or {}
    token = extra.get("token") or os.getenv("MAX_BOT_TOKEN", "")
    api_base = (
        extra.get("api_base_url")
        or os.getenv("MAX_API_BASE_URL", DEFAULT_API_BASE)
    ).rstrip("/")

    if not token:
        return {"success": False, "error": "MAX_BOT_TOKEN not configured"}

    url = f"{api_base}/messages"
    params: Dict[str, str] = {"user_id": chat_id}
    body: Dict[str, Any] = {
        "text": message[:MAX_MESSAGE_LENGTH],
        "format": "markdown",
    }

    async with httpx.AsyncClient(
        headers={"Authorization": token},
        timeout=httpx.Timeout(connect=15.0, read=30.0, write=15.0, pool=15.0),
    ) as client:
        try:
            resp = await client.post(url, params=params, json=body)
            if resp.status_code < 300:
                try:
                    data = resp.json()
                    msg_obj = data.get("message", {})
                    msg_id = str(msg_obj.get("message_id", ""))
                except Exception:
                    msg_id = ""
                return {"success": True, "message_id": msg_id}
            return {
                "success": False,
                "error": f"HTTP {resp.status_code}: {resp.text[:200]}",
            }
        except Exception as e:
            return {"success": False, "error": str(e)}


# ---------------------------------------------------------------------------
# Plugin entry point
# ---------------------------------------------------------------------------


def register(ctx) -> None:
    """Plugin entry point — called by the Hermes plugin system at startup."""
    ctx.register_platform(
        name="max",
        label="MAX",
        adapter_factory=lambda cfg: MaxAdapter(cfg),
        check_fn=check_requirements,
        validate_config=validate_config,
        is_connected=is_connected,
        required_env=["MAX_BOT_TOKEN", "MAX_WEBHOOK_URL"],
        install_hint="pip install httpx   # already a Hermes dependency",
        # Env-driven auto-configuration
        env_enablement_fn=_env_enablement,
        # Cron home-channel delivery
        cron_deliver_env_var="MAX_HOME_CHANNEL",
        # Out-of-process cron delivery
        standalone_sender_fn=_standalone_send,
        # Auth env vars
        allowed_users_env="MAX_ALLOWED_USERS",
        allow_all_env="MAX_ALLOW_ALL_USERS",
        max_message_length=MAX_MESSAGE_LENGTH,
        emoji="💬",
        pii_safe=False,
        allow_update_command=True,
        platform_hint=(
            "Вы общаетесь через мессенджер MAX (@max.ru). "
            "Поддерживается форматирование Markdown и HTML (используйте markdown). "
            "Максимальная длина сообщения — 4000 символов. "
            "Можно отправлять изображения, кнопки и вложения."
        ),
    )
