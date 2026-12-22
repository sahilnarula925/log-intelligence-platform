"""Common validated configuration for all three services."""
from typing import Literal
from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ConnectionSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", hide_input_in_errors=True)
    redis_url: str = "redis://localhost:6379/0"
    qdrant_url: str = "http://localhost:6333"
    qdrant_collection_prefix: str = Field(default="logs", min_length=1, max_length=100, pattern=r"^[A-Za-z0-9_.-]+$")
    partition_granularity: Literal["hour", "day"] = "hour"
    redis_stream_key: str = Field(default="logs:raw", min_length=1, max_length=128)
    retry_stream_key: str = Field(default="logs:retry", min_length=1, max_length=128)
    dlq_stream_key: str = Field(default="logs:dlq", min_length=1, max_length=128)
    dlq_replay_key: str = Field(default="logs:dlq:replayed", min_length=1, max_length=128)
    consumer_group: str = Field(default="processors", min_length=1, max_length=128)
    retry_consumer_group: str = Field(default="processors-retry", min_length=1, max_length=128)
    metrics_prefix: str = Field(default="stats", min_length=1, max_length=128, pattern=r"^[A-Za-z0-9:_-]+$")
    stream_max_len: int = Field(default=10000, ge=2, le=1000000)
    embedding_model: str = Field(default="all-MiniLM-L6-v2", min_length=1, max_length=256)
    sparse_model: str = Field(default="Qdrant/bm42-all-minilm-l6-v2-attentions", min_length=1, max_length=256)
    redis_connect_timeout_seconds: float = Field(default=5, gt=0, le=120, allow_inf_nan=False)
    redis_socket_timeout_seconds: float = Field(default=10, gt=1, le=120, allow_inf_nan=False)
    qdrant_timeout_seconds: float = Field(default=30, gt=0, le=300, allow_inf_nan=False)

    @field_validator("redis_url", "qdrant_url")
    @classmethod
    def validate_url_scheme(cls, value, info):
        schemes = ("redis://", "rediss://") if info.field_name == "redis_url" else ("http://", "https://")
        if not value.startswith(schemes):
            raise ValueError(f"{info.field_name} uses an unsupported URL scheme")
        return value

    @model_validator(mode="after")
    def distinct_stream_keys(self):
        names = [self.redis_stream_key, self.retry_stream_key, self.dlq_stream_key, self.dlq_replay_key]
        if len(set(names)) != len(names):
            raise ValueError("raw, retry, DLQ, and replay-marker keys must be distinct")
        return self
