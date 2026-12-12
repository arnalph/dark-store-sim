"""Application settings; environment values are read only when instantiated."""

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Environment-backed settings with cross-platform filesystem paths."""

    model_config = SettingsConfigDict(env_prefix="DARK_STORE_", extra="ignore")

    app_env: str = "development"
    db_path: Path = Path("data") / "dark_store.sqlite3"
    config_dir: Path = Path("config")
    export_dir: Path = Path("exports")
    static_dir: Path = Path("static")
    default_seed: int = 0
    default_time_scale: float = Field(default=1.0, gt=0)
    batch_flush_size: int = Field(default=100, gt=0)
    batch_flush_interval_s: float = Field(default=1.0, gt=0)
    export_max_rows_per_chunk: int = Field(default=10_000, gt=0)
    gcs_bucket: str | None = None
