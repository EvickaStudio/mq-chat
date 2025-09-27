from pydantic_settings import BaseSettings, SettingsConfigDict
from typing import Optional


class Settings(BaseSettings):
    """Chat Application Configuration"""

    model_config = SettingsConfigDict(
        env_file=".env", extra="ignore", env_prefix="CHAT_"
    )

    # RabbitMQ Connection Details
    HOST: str = "127.0.0.1"
    PORT: int = 5672
    VIRTUAL_HOST: str = "/"
    USERNAME: str = ""
    PASSWORD: str = ""

    # SSL/TLS Configuration
    USE_SSL: bool = False
    SSL_VERIFY: bool = True
    SSL_CA_CERT: Optional[str] = None
    SSL_CLIENT_CERT: Optional[str] = None
    SSL_CLIENT_KEY: Optional[str] = None

    # Connection Behavior
    CONNECTION_ATTEMPTS: int = 3
    RETRY_DELAY: int = 3
    HEARTBEAT: int = 60
    BLOCKED_CONNECTION_TIMEOUT: int = 30

    # Chat Application Specific
    EXCHANGE_NAME: str = "chat_exchange"


settings = Settings()
