
"""Application Configuration Management with Pydantic v2 Settings"""
from pathlib import Path
from typing import Optional
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse
from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_ENV_FILE = Path(__file__).resolve().parents[2] / ".env"


class Settings(BaseSettings):
    PROJECT_NAME: str = "Job360 AI-Powered Career Platform"
    API_V1_STR: str = "/api/v1"
    ENVIRONMENT: str = "development"
    DEBUG: bool = True
    LWD_API_BASE_URL: str = ""
    LWD_API_KEY: str = ""
    LWD_WEBHOOK_SECRET: str = ""
    AUTO_INIT_DB: bool = True
    EXPOSE_API_DOCS: Optional[bool] = None

    # CORS
    ALLOWED_ORIGINS: str = "http://localhost:3001,http://127.0.0.1:3001"

    # Database
    POSTGRES_USER: str = "job360_user"
    POSTGRES_PASSWORD: str = "job360_password"
    POSTGRES_DB: str = "job360_db"
    POSTGRES_HOST: str = "localhost"
    POSTGRES_PORT: int = 5432
    DATABASE_URL: str = "sqlite+aiosqlite:///./job360_local.db"

    @field_validator("DATABASE_URL", mode="before")
    @classmethod
    def normalize_database_url(cls, value: str) -> str:
        """Convert standard Render/Neon Postgres URLs to asyncpg-compatible URLs."""
        if not isinstance(value, str):
            return value
        url = value.strip()
        for prefix in (
            "postgres://",
            "postgresql://",
            "postgresql+psycopg2://",
            "postgresql+psycopg://",
        ):
            if url.startswith(prefix):
                url = "postgresql+asyncpg://" + url[len(prefix) :]
                break
        if url.startswith("postgresql+asyncpg://"):
            parsed = urlparse(url)
            if parsed.query:
                filtered_params = []
                for k, v in parse_qsl(parsed.query, keep_blank_values=True):
                    kl = k.lower()
                    if kl == "sslmode":
                        # asyncpg expects ssl=require/prefer/disable/verify-full etc.
                        filtered_params.append(("ssl", "require" if v == "verify-full" else v))
                    elif kl == "channel_binding":
                        continue
                    else:
                        filtered_params.append((k, v))
                url = urlunparse(parsed._replace(query=urlencode(filtered_params)))
        return url

    # Redis & Celery
    REDIS_URL: str = "redis://localhost:6379/0"
    CELERY_BROKER_URL: str = "redis://localhost:6379/0"
    CELERY_RESULT_BACKEND: str = "redis://localhost:6379/0"

    # Authentication & JWT
    JWT_SECRET_KEY: str = "development_secret_key_needs_override_in_production"
    JWT_ALGORITHM: str = "HS256"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 15
    REFRESH_TOKEN_EXPIRE_DAYS: int = 7

    # PyTorch & AI Services
    TORCH_DEVICE: str = "cpu"
    EMBEDDING_MODEL_NAME: str = "BAAI/bge-large-en-v1.5"
    CROSS_ENCODER_MODEL_NAME: str = "cross-encoder/ms-marco-MiniLM-L-6-v2"
    OPENAI_API_KEY: str = ""
    GROQ_API_KEY: str = ""
    GROQ_MODEL: str = "openai/gpt-oss-20b"

    # Stripe
    STRIPE_SECRET_KEY: str = ""
    STRIPE_WEBHOOK_SECRET: str = ""

    # Razorpay
    RAZORPAY_KEY_ID: str = ""
    RAZORPAY_KEY_SECRET: str = ""
    RAZORPAY_WEBHOOK_SECRET: str = ""

    # External Job Providers (India Aggregation)
    ADZUNA_APP_ID: str = ""
    ADZUNA_APP_KEY: str = ""
    JOOBLE_API_KEY: str = ""
    JSEARCH_RAPIDAPI_KEY: str = ""
    USAJOBS_API_KEY: str = ""
    USAJOBS_USER_AGENT_EMAIL: str = ""
    SULEKHA_API_KEY: str = ""
    SULEKHA_XML_API_URL: str = ""
    SULEKHA_PUBLISHER_ID: str = ""
    SULEKHA_API_KEY_PARAM: str = "apikey"
    SULEKHA_API_KEY_HEADER: str = ""
    JOB_SYNC_COUNTRY: str = "in"

    # Continuous USA Aggregation Scheduler & Freshness Policy
    USA_SYNC_SCHEDULER_ENABLED: bool = True
    USA_SYNC_CHECK_INTERVAL_SECONDS: int = 60
    USA_FRESHNESS_MAX_AGE_DAYS: int = 45
    USA_STALE_AGE_DAYS: int = 90
    USA_GREENHOUSE_INTERVAL_MINUTES: int = 360
    USA_LEVER_INTERVAL_MINUTES: int = 360
    USA_ASHBY_INTERVAL_MINUTES: int = 360
    USA_WORKDAY_INTERVAL_MINUTES: int = 480
    USA_ADZUNA_INTERVAL_MINUTES: int = 180
    USA_ADZUNA_PAUSED: bool = True
    USA_ADZUNA_MONTHLY_USED: int = 22
    USA_ADZUNA_MONTHLY_LIMIT: int = 25
    USA_JSEARCH_INTERVAL_MINUTES: int = 720
    USA_JOOBLE_INTERVAL_MINUTES: int = 1440
    USA_USAJOBS_INTERVAL_MINUTES: int = 360
    USA_USAJOBS_RESULTS_PER_PAGE: int = 500
    USA_USAJOBS_MAX_PAGES_PER_QUERY: int = 2
    USA_USAJOBS_REQUEST_DELAY_SECONDS: float = 0.4
    USA_USAJOBS_MAX_RETRIES: int = 3
    USA_USAJOBS_BASE_BACKOFF_SECONDS: float = 1.5
    USA_USAJOBS_MAX_BACKOFF_SECONDS: float = 20.0
    USA_SULEKHA_INTERVAL_MINUTES: int = 720
    USA_SMARTRECRUITERS_ENABLED: bool = False
    USA_SMARTRECRUITERS_INTERVAL_MINUTES: int = 480
    USA_SMARTRECRUITERS_FETCH_DETAILS: bool = True
    USA_SMARTRECRUITERS_MAX_PAGES_PER_BOARD: int = 20

    # Email & SMS OTP Delivery
    SENDGRID_API_KEY: str = ""
    SENDER_EMAIL: str = "alerts@job360.ai"
    SMTP_HOST: str = ""
    SMTP_PORT: int = 587
    SMTP_USER: str = ""
    SMTP_PASSWORD: str = ""
    SMTP_USE_TLS: bool = True
    TWILIO_ACCOUNT_SID: str = ""
    TWILIO_AUTH_TOKEN: str = ""
    TWILIO_FROM_NUMBER: str = ""
    FAST2SMS_API_KEY: str = ""

    model_config = SettingsConfigDict(
        env_file=str(_ENV_FILE),
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="ignore",
    )

    @model_validator(mode="after")
    def validate_production_security(self) -> "Settings":
        """Reject insecure default JWT secrets and DEBUG=True when running in production."""
        if (self.ENVIRONMENT or "").strip().lower() == "production":
            if self.DEBUG:
                raise ValueError("DEBUG must be False when ENVIRONMENT=production.")
            key = (self.JWT_SECRET_KEY or "").strip()
            if (
                not key
                or key == "development_secret_key_needs_override_in_production"
                or len(key) < 32
            ):
                raise ValueError(
                    "JWT_SECRET_KEY must be set to a strong (>=32 chars) secret in production."
                )
        return self


settings = Settings()
