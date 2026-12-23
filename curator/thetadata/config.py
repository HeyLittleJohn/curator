"""Configuration management using Pydantic Settings.

All settings can be configured via environment variables or CLI arguments.
"""

import math
from datetime import date
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Optional

from pydantic import Field, PostgresDsn, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# Schema name for every theta table, partition, and the theta Alembic version table.
THETA_SCHEMA: str = "theta"
ALEMBIC_VERSION_TABLE: str = "alembic_version_theta"

# First session of the Options Standard backfill (daily SPXW expirations).
BACKFILL_START: date = date(2022, 5, 16)

# Fixed window the initial revision partitions. Later months use add_partitions_ahead.
INITIAL_PARTITION_START: date = date(2022, 5, 1)
INITIAL_PARTITION_UNTIL: date = date(2028, 1, 1)

# Calendar DTE 0-5 is 1-minute; anything else on that contract-session is 15-minute.
INTERVAL_1M_SECONDS: int = 60
INTERVAL_15M_SECONDS: int = 900
ONE_MINUTE_MAX_CALENDAR_DTE: int = 5

# VS3D-style SPXW expiration windows, in calendar DTE.
# 0 through near: every listed expiration.
# Weekly Fridays that are not the third Friday: through weekly.
# Monthlies, quarterlies, and end-of-month: through standard, plus the next one through roll-in.
NEAR_EXPIRATION_DTE: int = 40
WEEKLY_EXPIRATION_DTE: int = 50
STANDARD_EXPIRATION_DTE: int = 183
ROLL_IN_EXPIRATION_DTE: int = 220

# ThetaData Options Standard allows 4 concurrent requests for the whole account.
OPTIONS_STANDARD_CONCURRENCY = 4
# Worker processes stay above the HTTP cap so a slot can be reused while another
# worker parses or writes. The HTTP gate still starts at the account cap.
DEFAULT_BACKFILL_WORKERS: int = 8
# Probe ceiling for the adaptive gate. The sustained limit stays at the account
# cap until a measured window shows headroom.
DEFAULT_CONCURRENCY_CEILING: int = 8
# Hard stop so a bad setting cannot open an unbounded number of connections.
ABSOLUTE_CONCURRENCY_CEILING: int = 32
DEFAULT_CONCURRENCY_WINDOW: int = 50
DEFAULT_CONCURRENCY_LATENCY_RATIO: float = 1.2
DEFAULT_CONCURRENCY_COOLDOWN: float = 30.0
# One HTTP attempt, including a body that keeps trickling. Above the read timeout.
DEFAULT_REQUEST_TOTAL_TIMEOUT: float = 300.0
# Whole job, including retries and the database write. A hung worker is requeued.
DEFAULT_JOB_TIMEOUT: float = 900.0
# Sessions kept planned ahead of the one currently draining.
DEFAULT_PLAN_AHEAD: int = 2
# Bytes of a history body kept in memory. Larger bodies spill to a temp file.
REQUEST_SPOOL_MAX_BYTES: int = 8 * 1024 * 1024
# Consecutive http_429 or terminal-unreachable job failures that stop a run.
# The client has already retried each failure. Unclaimed jobs stay pending.
CIRCUIT_FAILURE_LIMIT: int = 10

# Rows copied into Postgres per insert. A one-minute quote job is hundreds of
# thousands of rows. 50_000 keeps those jobs to a handful of temp-table copies
# without holding a whole session of greeks in one statement.
DEFAULT_BATCH_SIZE: int = 50_000


class BackfillMode(str, Enum):
    """Backfill mode selection."""

    FULL = "full"
    INCREMENTAL = "incremental"


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="THETADATA_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
    )

    # ThetaData API settings. Stick to one host: the terminal rejects a mix of
    # 127.0.0.1 and localhost with 476 WRONG_IP.
    api_base_url: str = Field(
        default="http://127.0.0.1:25503/v3",
        description="ThetaData API base URL",
    )
    api_connect_timeout: float = Field(
        default=10.0,
        description=(
            "Seconds to open a TCP connection to Theta Terminal. "
            "Env: THETADATA_API_CONNECT_TIMEOUT. Independent of the read timeout."
        ),
    )
    api_read_timeout: float = Field(
        default=120.0,
        description=(
            "Seconds to wait for the next bytes from Theta Terminal. "
            "Full-chain history can sit silent for longer than one contract. "
            "A body that keeps arriving is still bounded by api_total_timeout. "
            "Env: THETADATA_API_READ_TIMEOUT."
        ),
    )
    api_total_timeout: float = Field(
        default=DEFAULT_REQUEST_TOTAL_TIMEOUT,
        description=(
            "Seconds for one whole HTTP attempt, including a body that trickles. "
            "Env: THETADATA_API_TOTAL_TIMEOUT. This is what stops a hung stream "
            "when the per-read timeout does not fire."
        ),
    )
    api_timeout: float | None = Field(
        default=None,
        description=(
            "Legacy read timeout in seconds. Env: THETADATA_API_TIMEOUT. "
            "When set, and api_read_timeout is left at its default, this is the read timeout."
        ),
    )
    api_max_retries: int = Field(
        default=3,
        description=(
            "Retries after the first attempt for transient HTTP statuses other than 429, "
            "and for connect failures. Read timeouts and HTTP 429 use their own settings."
        ),
    )
    api_backoff_base: float = Field(
        default=0.25,
        description="Initial exponential backoff ceiling in seconds for non-429 retries",
    )
    api_backoff_cap: float = Field(
        default=8.0,
        description="Maximum exponential backoff ceiling in seconds for non-429 retries",
    )
    api_rate_limit_retries: int = Field(
        default=5,
        description=(
            "Retries after the first HTTP 429. Env: THETADATA_API_RATE_LIMIT_RETRIES. Independent of api_max_retries."
        ),
    )
    api_rate_limit_backoff_base: float = Field(
        default=2.0,
        description="First HTTP 429 backoff ceiling in seconds. Equal jitter draws from half of this up.",
    )
    api_rate_limit_backoff_cap: float = Field(
        default=60.0,
        description="Maximum HTTP 429 backoff ceiling in seconds",
    )
    api_retry_after_cap: float = Field(
        default=120.0,
        description=(
            "Safety ceiling for a numeric Retry-After, in seconds. "
            "The server value is not shortened to the short backoff cap. "
            "Env: THETADATA_API_RETRY_AFTER_CAP."
        ),
    )
    api_timeout_retries: int = Field(
        default=1,
        description=(
            "Retries after a read timeout. One retry keeps a stalled chain to two read timeouts "
            "instead of four. Connect timeouts stay on api_max_retries. "
            "Env: THETADATA_API_TIMEOUT_RETRIES."
        ),
    )
    api_timeout_cooldown: float = Field(
        default=8.0,
        description=(
            "Seconds to wait after a read timeout before the retry, so Theta Terminal can drop "
            "the timed-out query. Env: THETADATA_API_TIMEOUT_COOLDOWN."
        ),
    )
    api_rate_limit: int = Field(
        default=OPTIONS_STANDARD_CONCURRENCY,
        description=(
            "Starting account-wide in-flight request cap, shared by every worker. "
            "Configurable down, never above 4. The adaptive gate may probe above this "
            "only after a measured window shows headroom, and only up to api_concurrency_max."
        ),
    )
    api_concurrency_max: int = Field(
        default=DEFAULT_CONCURRENCY_CEILING,
        description=(
            "Highest in-flight HTTP count the adaptive gate may probe. Default 8. "
            "The sustained cap stays at api_rate_limit until a probe proves headroom. "
            "Env: THETADATA_API_CONCURRENCY_MAX."
        ),
    )
    api_concurrency_window: int = Field(
        default=DEFAULT_CONCURRENCY_WINDOW,
        description="Completed requests between adaptive-gate decisions. Env: THETADATA_API_CONCURRENCY_WINDOW.",
    )
    api_concurrency_latency_ratio: float = Field(
        default=DEFAULT_CONCURRENCY_LATENCY_RATIO,
        description=(
            "A probe is rejected when median latency exceeds the previous window by more than this factor. "
            "1.2 means 20 percent. Env: THETADATA_API_CONCURRENCY_LATENCY_RATIO."
        ),
    )
    api_concurrency_cooldown: float = Field(
        default=DEFAULT_CONCURRENCY_COOLDOWN,
        description=(
            "Seconds to wait after a 429, a timeout, or a rejected probe before raising the cap again. "
            "Env: THETADATA_API_CONCURRENCY_COOLDOWN."
        ),
    )
    lock_path: Path = Field(
        default=Path("/tmp/curator-theta.lock"),
        description="Per-machine lock. A second theta backfill or nightly refuses to start while it is held.",
    )

    # PostgreSQL settings
    database_url: Optional[PostgresDsn] = Field(
        default=None,
        description="PostgreSQL URL for the markets database. Theta tables use THETA_SCHEMA.",
    )
    db_pool_min_size: int = Field(
        default=5,
        description="Minimum database connection pool size per worker",
    )
    db_pool_max_size: int = Field(
        default=20,
        description="Maximum database connection pool size per worker",
    )

    # Worker settings
    worker_count: Optional[int] = Field(
        default=None,
        description=(
            "Worker processes. Default 8, above the account HTTP cap, so a slot can be "
            "reused while another worker parses or writes. Env: THETADATA_WORKER_COUNT."
        ),
    )
    job_timeout: float = Field(
        default=DEFAULT_JOB_TIMEOUT,
        description=(
            "Seconds before a claimed job is treated as stuck. The job is requeued once, "
            "then failed. Env: THETADATA_JOB_TIMEOUT."
        ),
    )
    plan_ahead: int = Field(
        default=DEFAULT_PLAN_AHEAD,
        description=(
            "Sessions to keep planned while earlier sessions are still downloading. Env: THETADATA_PLAN_AHEAD."
        ),
    )
    batch_size: int = Field(
        default=DEFAULT_BATCH_SIZE,
        description="Fact rows copied into Postgres per insert. Env: THETADATA_BATCH_SIZE.",
    )
    # Near-dated 1-minute quotes use expiration=* with max_dte set to the
    # farthest covered expiration, collapsing 5-6 per-expiration requests into
    # one per session. Enabled by default; set false to stay per expiration.
    bulk_1m_quotes: bool = Field(
        default=True,
        description=(
            "Request near-dated 1-minute quotes with expiration=* and max_dte "
            "(one request per session when more than one near-dated expiration is pending). "
            "Default on. Env: THETADATA_BULK_1M_QUOTES."
        ),
    )
    # Fifteen-minute expiration=* . Off until someone benchmarks a session.
    # The terminal accepts the request at 1m and above. That does not show it
    # returns inside the read timeout. Greeks also run Black-Scholes for every
    # expiration in the request. One timeout would fail the whole far chain.
    bulk_15m_quotes: bool = Field(
        default=False,
        description=(
            "Request 15-minute quotes with expiration=* (one request per session). "
            "1-minute quotes are controlled by THETADATA_BULK_1M_QUOTES. Env: THETADATA_BULK_15M_QUOTES."
        ),
    )
    bulk_15m_ohlc: bool = Field(
        default=False,
        description=(
            "Request 15-minute OHLC with expiration=* (one request per session). "
            "1-minute OHLC stays per expiration. Env: THETADATA_BULK_15M_OHLC."
        ),
    )
    bulk_15m_greeks: bool = Field(
        default=False,
        description=(
            "Request 15-minute first-order greeks with expiration=*. "
            "The terminal computes Black-Scholes for every expiration in that request "
            "and may hit the read timeout. Default off. Env: THETADATA_BULK_15M_GREEKS."
        ),
    )

    # Backfill settings
    backfill_mode: BackfillMode = Field(
        default=BackfillMode.FULL,
        description="Backfill mode: 'full' or 'incremental'",
    )

    @field_validator("database_url", mode="before")
    @classmethod
    def validate_database_url(cls, v: Optional[str]) -> Optional[str]:
        """Ensure database URL uses asyncpg driver."""
        if v is None:
            return v
        if v.startswith("postgresql://"):
            return v.replace("postgresql://", "postgresql+asyncpg://", 1)
        return v

    @field_validator("api_rate_limit")
    @classmethod
    def cap_account_concurrency(cls, value: int) -> int:
        """Keep the request cap inside the Options Standard account limit.

        Args:
            value: Configured in-flight request cap.

        Returns:
            The same value when it is between 1 and 4.

        Raises:
            ValueError: The cap is below 1 or above 4.
        """
        if value < 1:
            raise ValueError("api_rate_limit must be at least 1")
        if value > OPTIONS_STANDARD_CONCURRENCY:
            raise ValueError(
                f"api_rate_limit cannot exceed {OPTIONS_STANDARD_CONCURRENCY}, the Options Standard account cap"
            )
        return value

    @field_validator("api_connect_timeout", "api_read_timeout", "api_total_timeout", "job_timeout")
    @classmethod
    def timeout_is_positive(cls, value: float) -> float:
        """Reject a socket timeout that is not a positive finite number.

        Args:
            value: Connect, read, total, or job timeout in seconds.

        Returns:
            The same value when it is finite and greater than zero.

        Raises:
            ValueError: The timeout is not finite or is not positive. ``inf``
                and ``nan`` would disable the socket timeout.
        """
        if not math.isfinite(value) or value <= 0:
            raise ValueError("timeout must be a finite number of seconds greater than 0")
        return value

    @field_validator("api_timeout")
    @classmethod
    def legacy_timeout_is_positive(cls, value: float | None) -> float | None:
        """Reject a legacy read timeout that is not a positive finite number.

        Args:
            value: ``api_timeout`` when the caller set it, otherwise ``None``.

        Returns:
            The same value.

        Raises:
            ValueError: The timeout is set and is not finite or not positive.
                ``inf`` and ``nan`` would disable the read timeout.
        """
        if value is not None and (not math.isfinite(value) or value <= 0):
            raise ValueError("api_timeout must be a finite number of seconds greater than 0")
        return value

    @field_validator("batch_size")
    @classmethod
    def batch_size_is_positive(cls, value: int) -> int:
        """Reject an insert batch that cannot hold a row.

        Args:
            value: Configured batch size.

        Returns:
            The same value when it is at least 1.

        Raises:
            ValueError: The batch size is below 1.
        """
        if value < 1:
            raise ValueError("batch_size must be >= 1")
        return value

    @field_validator("api_concurrency_max")
    @classmethod
    def concurrency_ceiling_is_bounded(cls, value: int) -> int:
        """Keep the probe ceiling inside a finite range.

        Args:
            value: Configured adaptive-gate maximum.

        Returns:
            The same value when it is between 1 and 32.

        Raises:
            ValueError: The ceiling is below 1 or above 32.
        """
        if value < 1 or value > ABSOLUTE_CONCURRENCY_CEILING:
            raise ValueError(f"api_concurrency_max must be between 1 and {ABSOLUTE_CONCURRENCY_CEILING}")
        return value

    @field_validator("api_concurrency_window", "plan_ahead")
    @classmethod
    def positive_count(cls, value: int) -> int:
        """Reject a window or plan depth below 1.

        Args:
            value: Completed-request window, or sessions kept planned ahead.

        Returns:
            The same value when it is at least 1.

        Raises:
            ValueError: The count is below 1.
        """
        if value < 1:
            raise ValueError("count must be >= 1")
        return value

    @field_validator("api_concurrency_latency_ratio")
    @classmethod
    def latency_ratio_is_usable(cls, value: float) -> float:
        """Reject a latency slack that cannot compare two windows.

        Args:
            value: Maximum median-latency growth that still counts as stable.

        Returns:
            The same value when it is finite and at least 1.

        Raises:
            ValueError: The ratio is below 1, infinite, or NaN.
        """
        if not math.isfinite(value) or value < 1:
            raise ValueError("api_concurrency_latency_ratio must be a finite number >= 1")
        return value

    @field_validator("api_concurrency_cooldown")
    @classmethod
    def cooldown_is_usable(cls, value: float) -> float:
        """Reject a negative or non-finite probe cooldown.

        Args:
            value: Seconds to lock the ceiling after a backoff.

        Returns:
            The same value when it is finite and at least zero.

        Raises:
            ValueError: The cooldown is negative, infinite, or NaN.
        """
        if not math.isfinite(value) or value < 0:
            raise ValueError("api_concurrency_cooldown must be a finite number of seconds >= 0")
        return value

    @field_validator("api_max_retries", "api_rate_limit_retries", "api_timeout_retries")
    @classmethod
    def retries_are_bounded(cls, value: int) -> int:
        """Reject a negative retry count.

        Args:
            value: Retries after the first attempt.

        Returns:
            The same value when it is zero or greater.

        Raises:
            ValueError: The count is negative.
        """
        if value < 0:
            raise ValueError("retry count must be >= 0")
        return value

    @field_validator(
        "api_backoff_base",
        "api_backoff_cap",
        "api_rate_limit_backoff_base",
        "api_rate_limit_backoff_cap",
        "api_retry_after_cap",
        "api_timeout_cooldown",
    )
    @classmethod
    def backoff_timing_is_usable(cls, value: float) -> float:
        """Reject a backoff timing that is negative or not finite.

        Args:
            value: Delay, ceiling, or cooldown in seconds.

        Returns:
            The same value when it is finite and at least zero.

        Raises:
            ValueError: The timing is negative, infinite, or NaN. ``inf`` would
                sleep forever.
        """
        if not math.isfinite(value) or value < 0:
            raise ValueError("backoff timing must be a finite number of seconds >= 0")
        return value

    @model_validator(mode="after")
    def backoff_cap_covers_base(self) -> "Settings":
        """Require each backoff ceiling to sit at or above its base delay.

        Returns:
            This settings object.

        Raises:
            ValueError: A cap is below its base.
        """
        if self.api_backoff_cap < self.api_backoff_base:
            raise ValueError("api_backoff_cap must be >= api_backoff_base")
        if self.api_rate_limit_backoff_cap < self.api_rate_limit_backoff_base:
            raise ValueError("api_rate_limit_backoff_cap must be >= api_rate_limit_backoff_base")
        if self.api_concurrency_max < self.api_rate_limit:
            raise ValueError("api_concurrency_max must be >= api_rate_limit")
        return self

    @model_validator(mode="after")
    def apply_legacy_read_timeout(self) -> "Settings":
        """Treat ``api_timeout`` as the read timeout when the new setting is omitted.

        ``THETADATA_API_READ_TIMEOUT`` wins when both are set. After this runs,
        ``api_timeout`` equals the effective read timeout so older readers of
        that field still see it.

        Returns:
            This settings object. ``api_timeout`` matches the effective read timeout.
        """
        legacy = self.api_timeout
        legacy_set = "api_timeout" in self.model_fields_set and legacy is not None
        read_set = "api_read_timeout" in self.model_fields_set
        if legacy_set and not read_set and legacy is not None:
            self.api_read_timeout = float(legacy)
        self.api_timeout = self.api_read_timeout
        if self.api_total_timeout < self.api_read_timeout:
            raise ValueError("api_total_timeout must be >= api_read_timeout")
        return self

    @property
    def effective_worker_count(self) -> int:
        """Return the worker process count.

        Returns:
            ``worker_count`` when it is set, otherwise 8.
        """
        if self.worker_count is not None:
            return self.worker_count
        return DEFAULT_BACKFILL_WORKERS

    @property
    def asyncpg_dsn(self) -> Optional[str]:
        """Get database URL formatted for asyncpg (without +asyncpg)."""
        if self.database_url is None:
            return None
        url = str(self.database_url)
        return url.replace("postgresql+asyncpg://", "postgresql://")


@lru_cache
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()
