# RabbitMQ Chat Application

Just a simple chat application using RabbitMQ.

## Usage

This project uses uv, if you only work with pip, you can install uv with `pip install uv` or install the packages directly with `pip install pika pydantic-settings`.

```bash
# Clone the repository
git clone https://github.com/EvickaStudio/mq-chat.git

# Install the dependencies
uv sync

# Set the environment variables
cp .env.example .env

# Run the application
uv run chat.py
```

### Configuration

Set environment variables via `.env` (preferred) or your shell. All variables are prefixed with `CHAT_`:

- `CHAT_HOST` (default `127.0.0.1`)
- `CHAT_PORT` (default `5672`)
- `CHAT_VIRTUAL_HOST` (default `/`)
- `CHAT_USERNAME`
- `CHAT_PASSWORD`
- `CHAT_EXCHANGE_NAME` (default `chat_exchange`)
- `CHAT_USE_SSL` (default `false`)
- `CHAT_SSL_VERIFY` (default `true`)
- `CHAT_SSL_CA_CERT` (path to CA bundle, optional)
- `CHAT_SSL_CLIENT_CERT` (path to client cert, optional)
- `CHAT_SSL_CLIENT_KEY` (path to client key, optional)
- `CHAT_CONNECTION_ATTEMPTS` (default `3`)
- `CHAT_RETRY_DELAY` (seconds, default `3`)
- `CHAT_HEARTBEAT` (seconds, default `60`)
- `CHAT_BLOCKED_CONNECTION_TIMEOUT` (seconds, default `30`)

To enable TLS with server verification, set `CHAT_USE_SSL=true` and provide `CHAT_SSL_CA_CERT` pointing to the CA file that signed your RabbitMQ server certificate. For mutual TLS, also set `CHAT_SSL_CLIENT_CERT` and `CHAT_SSL_CLIENT_KEY`.
