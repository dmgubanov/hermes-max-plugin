# Hermes Agent — MAX Messenger Plugin

Плагин добавляет [MAX](https://max.ru) (российский мессенджер от VK Group) как канал общения для [Hermes Agent](https://github.com/NousResearch/hermes-agent).

## Возможности

- 📩 Приём текстовых сообщений через Webhook API
- 📤 Отправка ответов с форматированием Markdown
- 🔐 Белый список пользователей
- 🔄 Автоматический реконнект вебхука
- 🖼️ Отправка изображений

## Установка

```bash
# Клонируй в директорию плагинов Hermes:
cd ~/.hermes/plugins/
git clone https://github.com/dmgubanov/hermes-max-plugin.git max

# Добавь в plugins.enabled в config.yaml:
hermes plugins enable max-platform

# Пропиши переменные в ~/.hermes/.env:
# MAX_BOT_TOKEN=токен_бота
# MAX_WEBHOOK_URL=https://твой-домен.ru/max/webhook
# MAX_ALLOWED_USERS=ID_пользователя
```

## Настройка

### 1. Получение токена бота

Зайди на [платформу MAX для партнёров](https://business.max.ru/self), создай и верифицируй организацию (доступно для юрлиц и ИП РФ), затем:

Чат-боты → Создать бота → дождись модерации → Интеграция → Получить токен

### 2. Webhook URL

MAX требует HTTPS на порту 443 с доверенным сертификатом. Если Hermes на локальной машине — используй reverse-прокси через VPS (nginx + Let's Encrypt) с SSH-туннелем:

```
MAX API → https://твой-домен.ru/max/webhook → VPS nginx → SSH tunnel → Hermes
```

### 3. Переменные окружения

| Переменная | Обязательно | Описание |
|-----------|-------------|----------|
| `MAX_BOT_TOKEN` | Да | Токен бота из платформы MAX |
| `MAX_WEBHOOK_URL` | Да | Публичный HTTPS URL для приёма событий |
| `MAX_ALLOWED_USERS` | Нет | ID пользователей через запятую |
| `MAX_WEBHOOK_SECRET` | Нет | Секрет для проверки подписи webhook |
| `MAX_WEBHOOK_PORT` | Нет | Локальный порт (по умолчанию: 8790) |
| `MAX_WEBHOOK_HOST` | Нет | Локальный хост (по умолчанию: 127.0.0.1) |

### 4. Запуск

```bash
hermes gateway restart
```

## Архитектура

```
MAX API (platform-api.max.ru)
       │
       ▼
   Webhook POST
       │
       ▼
┌──────────────────────┐
│  VPS / Reverse Proxy │  ← nginx + Let's Encrypt
│  max-webhook.example │     (порт 443)
└──────────┬───────────┘
           │ SSH-туннель
           ▼
┌──────────────────────┐
│  Hermes Gateway      │  ← Плагин MAX
│  (127.0.0.1:8790)    │     asyncio HTTP-сервер
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  AIAgent             │  ← Обработка сообщений
│  (DeepSeek / etc.)   │     Отправка ответа через
└──────────────────────┘     POST /messages API
```

## Ограничения

- Боты доступны только юрлицам и ИП — резидентам РФ
- Каждый бот проходит модерацию перед публикацией
- Голосовые сообщения не поддерживаются webhook-API
- Лимит: 4000 символов на сообщение, 30 запросов/сек

## Автозапуск (Windows)

Пример скрипта для автозапуска SSH-туннеля и gateway при входе в систему:

```python
# autostart.py — положи в Startup
import subprocess, sys, time

SSH_KEY = r"C:\Users\<user>\.ssh\hermes_tunnel"
VPS = "root@твой-сервер"

# SSH tunnel
subprocess.Popen([
    "ssh", "-i", SSH_KEY, "-N", "-R", "8790:127.0.0.1:8790", VPS
], creationflags=0x08000000)  # CREATE_NO_WINDOW

# Hermes gateway
subprocess.Popen([
    sys.executable, "-m", "hermes_cli.main", "gateway", "run"
], creationflags=0x08000000)
```

## Лицензия

MIT
