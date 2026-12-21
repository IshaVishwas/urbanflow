"""Spark-specific configuration loader for UrbanFlow."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from urbanflow.config import UrbanFlowConfig, _parse_yaml, load_config

VALID_OUTPUT_FORMATS = {"delta", "parquet"}


@dataclass(frozen=True)
class SparkConfig:
    """Spark runtime and output path configuration."""

    output_root: Path
    shuffle_partitions: int
    base: UrbanFlowConfig
    output_format: str = "parquet"

    @property
    def silver_dir(self) -> Path:
        return self.output_root / "silver"

    @property
    def gold_dir(self) -> Path:
        return self.output_root / "gold"


def load_spark_config(
    project_root: Path | None = None,
    spark_config_path: Path | None = None,
    output_format: str | None = None,
) -> SparkConfig:
    """Load Spark configuration from configs/spark.yaml alongside UrbanFlowConfig."""
    root = (project_root or Path.cwd()).resolve()
    base = load_config(project_root=root)

    yaml_path = spark_config_path or (root / "configs" / "spark.yaml")
    raw = _parse_yaml(yaml_path) if yaml_path.exists() else {}
    spark_raw = raw.get("spark", raw)

    fmt = (output_format or str(spark_raw.get("output_format", "delta"))).strip().lower()
    if fmt not in VALID_OUTPUT_FORMATS:
        raise ValueError(f"Unsupported output_format={fmt!r}; expected one of {sorted(VALID_OUTPUT_FORMATS)}")

    parquet_root_raw = Path(str(spark_raw.get("output_root", "data/spark")))
    delta_root_raw = Path(str(spark_raw.get("delta_output_root", "data/delta")))
    chosen_raw = delta_root_raw if fmt == "delta" else parquet_root_raw
    output_root = chosen_raw if chosen_raw.is_absolute() else (root / chosen_raw)

    env_partitions = os.environ.get("URBANFLOW_SPARK_SHUFFLE_PARTITIONS")
    shuffle_partitions = int(
        env_partitions if env_partitions is not None else spark_raw.get("shuffle_partitions", 16)
    )

    return SparkConfig(
        output_root=output_root,
        shuffle_partitions=shuffle_partitions,
        base=base,
        output_format=fmt,
    )
