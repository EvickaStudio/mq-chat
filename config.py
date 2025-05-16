from pydantic_settings import BaseSettings, SettingsConfigDict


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

    # Chat Application Specific
    EXCHANGE_NAME: str = "chat_exchange"


settings = Settings()
