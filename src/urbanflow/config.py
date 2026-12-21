"""Configuration management for UrbanFlow."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class RetryConfig:
    """HTTP retry and backoff settings."""

    max_attempts: int = 6
    base_backoff_seconds: float = 2.0
    max_backoff_seconds: float = 30.0


@dataclass(frozen=True)
class SocrataSourceConfig:
    """Configuration for a Socrata Open Data endpoint."""

    name: str
    domain: str
    dataset_id: str
    page_size: int = 5000
    request_timeout_seconds: int = 90
    retry: RetryConfig = field(default_factory=RetryConfig)


@dataclass(frozen=True)
class PilotConfig:
    """Configurable bounded historical ingestion pilot settings."""

    link_ids: list[str]
    start_date: str
    end_date: str
    page_size: int = 2000
    max_rows_per_segment: int | None = 5000


@dataclass(frozen=True)
class CongestionThresholdsConfig:
    """Configurable speed reduction percentage thresholds for condition classification."""

    moderate_reduction_pct: float = 20.0
    heavy_reduction_pct: float = 40.0
    severe_reduction_pct: float = 60.0


@dataclass(frozen=True)
class SeverityWeightsConfig:
    """Configurable weights for composite congestion intensity (0-100)."""

    reduction_pct_weight: float = 0.70
    iqr_z_weight: float = 0.30
    iqr_z_cap: float = 4.0
    iqr_floor_mph: float = 2.0


@dataclass(frozen=True)
class GoldConfig:
    """Configurable Gold baseline, fallback, and congestion parameters."""

    min_samples_dow_hour: int = 10
    min_samples_hour_of_day: int = 10
    min_samples_link_overall: int = 5
    min_baseline_speed_mph: float = 1.0
    exclude_zero_speed_from_baseline: bool = True
    exclude_same_episode_when_multi_date: bool = True
    congestion_thresholds: CongestionThresholdsConfig = field(
        default_factory=CongestionThresholdsConfig
    )
    severity_weights: SeverityWeightsConfig = field(default_factory=SeverityWeightsConfig)


@dataclass(frozen=True)
class UrbanFlowConfig:
    """Top-level runtime configuration."""

    source: SocrataSourceConfig
    pilot: PilotConfig
    data_dir: Path
    log_level: str
    app_token: str | None = None
    gold: GoldConfig = field(default_factory=GoldConfig)

    @property
    def bronze_dir(self) -> Path:
        return self.data_dir / "bronze"

    @property
    def silver_dir(self) -> Path:
        return self.data_dir / "silver"

    @property
    def gold_dir(self) -> Path:
        return self.data_dir / "gold"


def load_dotenv_file(dotenv_path: Path) -> None:
    """Load key=value pairs from a .env file without overriding existing env vars."""
    if not dotenv_path.exists():
        return
    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def _parse_yaml(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")
    with path.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Expected mapping at root of {path}")
    return data


def _parse_gold_config(analytics_path: Path) -> GoldConfig:
    if not analytics_path.exists():
        return GoldConfig()
    raw = _parse_yaml(analytics_path).get("gold", {})
    thresh_raw = raw.get("congestion_thresholds", {})
    weights_raw = raw.get("severity_weights", {})
    return GoldConfig(
        min_samples_dow_hour=int(raw.get("min_samples_dow_hour", 10)),
        min_samples_hour_of_day=int(raw.get("min_samples_hour_of_day", 10)),
        min_samples_link_overall=int(raw.get("min_samples_link_overall", 5)),
        min_baseline_speed_mph=float(raw.get("min_baseline_speed_mph", 1.0)),
        exclude_zero_speed_from_baseline=bool(raw.get("exclude_zero_speed_from_baseline", True)),
        exclude_same_episode_when_multi_date=bool(
            raw.get("exclude_same_episode_when_multi_date", True)
        ),
        congestion_thresholds=CongestionThresholdsConfig(
            moderate_reduction_pct=float(thresh_raw.get("moderate_reduction_pct", 20.0)),
            heavy_reduction_pct=float(thresh_raw.get("heavy_reduction_pct", 40.0)),
            severe_reduction_pct=float(thresh_raw.get("severe_reduction_pct", 60.0)),
        ),
        severity_weights=SeverityWeightsConfig(
            reduction_pct_weight=float(weights_raw.get("reduction_pct_weight", 0.70)),
            iqr_z_weight=float(weights_raw.get("iqr_z_weight", 0.30)),
            iqr_z_cap=float(weights_raw.get("iqr_z_cap", 4.0)),
            iqr_floor_mph=float(weights_raw.get("iqr_floor_mph", 2.0)),
        ),
    )


def load_config(
    project_root: Path | None = None,
    config_path: Path | None = None,
    analytics_config_path: Path | None = None,
) -> UrbanFlowConfig:
    """Load UrbanFlow configuration from YAML and environment variables."""
    root = (project_root or Path.cwd()).resolve()
    load_dotenv_file(root / ".env")

    yaml_path = config_path or (root / "configs" / "sources.yaml")
    raw = _parse_yaml(yaml_path)
    gold_cfg = _parse_gold_config(analytics_config_path or (root / "configs" / "analytics.yaml"))

    src_raw = raw["source"]
    retry_raw = src_raw.get("retry", {})
    source = SocrataSourceConfig(
        name=str(src_raw["name"]),
        domain=str(src_raw["domain"]),
        dataset_id=str(src_raw["dataset_id"]),
        page_size=int(src_raw.get("page_size", 5000)),
        request_timeout_seconds=int(src_raw.get("request_timeout_seconds", 90)),
        retry=RetryConfig(
            max_attempts=int(retry_raw.get("max_attempts", 6)),
            base_backoff_seconds=float(retry_raw.get("base_backoff_seconds", 2.0)),
            max_backoff_seconds=float(retry_raw.get("max_backoff_seconds", 30.0)),
        ),
    )

    pilot_raw = raw["pilot"]
    max_rows = pilot_raw.get("max_rows_per_segment")
    pilot = PilotConfig(
        link_ids=[str(link_id) for link_id in pilot_raw["link_ids"]],
        start_date=str(pilot_raw["start_date"]),
        end_date=str(pilot_raw["end_date"]),
        page_size=int(pilot_raw.get("page_size", 2000)),
        max_rows_per_segment=int(max_rows) if max_rows is not None else None,
    )

    data_dir_raw = Path(os.environ.get("URBANFLOW_DATA_DIR", "data"))
    data_dir = data_dir_raw if data_dir_raw.is_absolute() else (root / data_dir_raw)

    app_token = os.environ.get("SOCRATA_APP_TOKEN") or None
    log_level = os.environ.get("URBANFLOW_LOG_LEVEL", "INFO").upper()

    return UrbanFlowConfig(
        source=source,
        pilot=pilot,
        data_dir=data_dir,
        log_level=log_level,
        app_token=app_token,
        gold=gold_cfg,
    )
