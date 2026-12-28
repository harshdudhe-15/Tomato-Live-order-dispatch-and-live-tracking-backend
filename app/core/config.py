from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

INSECURE_JWT_DEFAULTS = {
    "",
    "replace-with-a-secure-secret",
    "replace-with-a-secure-secret-min-32-chars-for-production",
    "changeme",
    "secret",
    "dev-secret",
}


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Application
    app_name: str = "Tomato Live"
    app_env: Literal["development", "test", "staging", "production"] = "development"
    debug: bool = False
    port: int = 8000
    log_level: str = "INFO"
    cors_allowed_origins: str = ""

    # Infrastructure
    database_url: str = "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato"
    redis_url: str = "redis://localhost:6379/0"
    celery_broker_url: str = ""
    celery_result_backend: str = ""
    celery_ignore_result: bool = True
    celery_result_expires_seconds: int = 60
    celery_broker_pool_limit: int = 2
    celery_task_default_queue: str = "dispatch"

    db_pool_size: int = 20
    db_max_overflow: int = 20
    db_pool_recycle_seconds: int = 1800
    db_pool_timeout_seconds: int = 15
    redis_max_connections: int = 100

    # Security / JWT
    jwt_secret: str = "replace-with-a-secure-secret-min-32-chars-for-production"
    jwt_algorithm: str = "HS256"
    jwt_access_token_expire_minutes: int = 1440
    tracking_token_expire_minutes: int = 120
    auth_actor_cache_ttl_seconds: float = 5.0

    # Evaluation
    enable_eval_endpoints: bool = True
    eval_max_riders_per_call: int = 500
    eval_max_restaurants_per_call: int = 200
    eval_max_customers_per_call: int = 500

    # Payments / Webhooks
    payment_webhook_secret: str = "whsec_aiopen_r2_test"
    webhook_tolerance_seconds: int = 300
    webhook_future_skew_seconds: int = 60

    # Dispatch & Location
    dispatch_radius_km: float = 5.0
    dispatch_max_radius_km: float = 10.0
    dispatch_candidate_page_size: int = 50
    offer_ttl_seconds: int = 30
    dispatch_retry_seconds: int = 5
    dispatch_cycle_cooldown_seconds: int = 10
    rider_offline_seconds: int = 60
    dispatch_reconcile_interval_seconds: int = 5
    offer_expiry_sweep_interval_seconds: int = 3
    offline_sweep_interval_seconds: int = 10
    outbox_poll_interval_seconds: float = 1.0
    outbox_batch_size: int = 100
    outbox_max_attempts: int = 20
    rider_ping_future_skew_seconds: int = 30
    rider_ping_max_age_seconds: int = 300

    # Batching (Bonus B1)
    enable_batching: bool = True
    max_batch_size: int = 2
    batch_pickup_radius_km: float = 1.0
    batch_dropoff_radius_km: float = 2.0
    max_batch_detour_ratio: float = 0.25
    max_batch_added_minutes: float = 5.0

    # Surge (Bonus B2)
    enable_surge: bool = True
    surge_grid_degrees: float = 0.02
    surge_busy_threshold: float = 1.0
    surge_high_threshold: float = 2.0
    surge_radius_multiplier: float = 1.4
    surge_eta_busy_multiplier: float = 1.1
    surge_eta_high_multiplier: float = 1.25

    # Distributed Rate Limiting (Bonus B3)
    enable_rate_limiting: bool = True
    rate_limit_fail_open: bool = True
    rate_limit_order_create_per_min: int = 60
    rate_limit_location_per_min: int = 120
    rate_limit_offer_poll_per_min: int = 120
    rate_limit_offer_accept_per_min: int = 120
    rate_limit_support_per_min: int = 30
    rate_limit_login_per_min: int = 20
    rate_limit_webhook_per_min: int = 600

    # AI Support (M7)
    ai_provider: str = "gemini"
    gemini_api_key: str = ""
    gemini_model: str = "gemini-3.5-flash-lite"
    ai_timeout_seconds: float = 15.0
    ai_max_tool_calls: int = 6

    # ETA
    eta_road_distance_multiplier: float = 1.25
    eta_default_speed_kmh: float = 25.0
    eta_min_speed_kmh: float = 8.0
    eta_max_speed_kmh: float = 60.0
    eta_pickup_handling_seconds: int = 120
    eta_speed_smoothing_alpha: float = 0.35

    # Delay classification thresholds
    delay_payment_pending_seconds: int = 120
    delay_acceptance_seconds: int = 180
    delay_preparation_seconds: int = 900
    delay_no_rider_seconds: int = 60
    delay_offer_timeout_count: int = 2
    delay_pickup_seconds: int = 420
    delay_delivery_buffer_seconds: int = 180

    # SSE & Redis Memory Guardrails
    sse_heartbeat_seconds: float = 15.0
    sse_stream_max_len: int = 50
    sse_stream_ttl_seconds: int = 3600
    rider_active_orders_ttl_seconds: int = 7200
    redis_memory_warn_pct: float = 75.0
    redis_memory_critical_pct: float = 90.0
    redis_dispatch_backlog_limit: int = 50
    redis_maintenance_backlog_limit: int = 20
    worker_heartbeat_ttl_seconds: int = 60

    @field_validator("database_url")
    @classmethod
    def validate_db_url(cls, value: str) -> str:
        if not value.startswith(("postgresql+asyncpg://", "postgresql://", "postgres://")):
            raise ValueError("DATABASE_URL must be a PostgreSQL URL.")
        # Render / managed hosts inject postgres:// or postgresql://; asyncpg driver is required.
        if value.startswith("postgres://"):
            return "postgresql+asyncpg://" + value[len("postgres://"):]
        if value.startswith("postgresql://"):
            return "postgresql+asyncpg://" + value[len("postgresql://"):]
        return value

    @field_validator("offer_ttl_seconds", "rider_offline_seconds")
    @classmethod
    def validate_positive_ints(cls, value: int) -> int:
        if value <= 0:
            raise ValueError("Timer values must be positive integers.")
        return value

    @model_validator(mode="after")
    def validate_production_secrets(self) -> Settings:
        if not self.celery_broker_url.strip():
            self.celery_broker_url = self.redis_url
        if self.app_env == "production":
            if self.jwt_secret in INSECURE_JWT_DEFAULTS or len(self.jwt_secret) < 32:
                raise ValueError(
                    "Production JWT_SECRET must be set to a strong secret of at least 32 characters."
                )
            if not self.payment_webhook_secret:
                raise ValueError("PAYMENT_WEBHOOK_SECRET must be configured in production.")
        return self

    @property
    def cors_origins_list(self) -> list[str]:
        if not self.cors_allowed_origins.strip():
            return []
        return [o.strip() for o in self.cors_allowed_origins.split(",") if o.strip()]

    @property
    def sync_database_url(self) -> str:
        """Convert asyncpg URL to a sync psycopg2 URL for Alembic if needed."""
        return (
            self.database_url.replace("postgresql+asyncpg://", "postgresql+psycopg2://")
            .replace("postgres://", "postgresql+psycopg2://")
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
