from functools import lru_cache

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    database_url: str = "postgresql+asyncpg://webhook_app:webhook_app@localhost:5432/webhook_app"
    openai_api_key: str | None = None
    openai_model: str = "gpt-5.4-mini"
    openai_timeout_seconds: float = Field(default=45.0, gt=0)
    worker_poll_interval_seconds: float = Field(default=1.0, gt=0)
    worker_max_attempts: int = Field(default=3, ge=1)
    worker_lease_seconds: int = Field(default=60, ge=10)
    max_webhook_body_bytes: int = Field(default=1_048_576, ge=1024)
    log_level: str = "INFO"

    @model_validator(mode="after")
    def validate_processing_timeout(self) -> "Settings":
        if self.openai_timeout_seconds >= self.worker_lease_seconds:
            raise ValueError("OPENAI_TIMEOUT_SECONDS must be less than WORKER_LEASE_SECONDS")
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()
