"""Spark-specific configuration loader for UrbanFlow."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from urbanflow.config import UrbanFlowConfig, _parse_yaml, load_config


@dataclass(frozen=True)
class SparkConfig:
    """Spark runtime and output path configuration."""

    output_root: Path
    shuffle_partitions: int
    base: UrbanFlowConfig

    @property
    def silver_dir(self) -> Path:
        return self.output_root / "silver"

    @property
    def gold_dir(self) -> Path:
        return self.output_root / "gold"


def load_spark_config(
    project_root: Path | None = None,
    spark_config_path: Path | None = None,
) -> SparkConfig:
    """Load Spark configuration from configs/spark.yaml alongside UrbanFlowConfig."""
    root = (project_root or Path.cwd()).resolve()
    base = load_config(project_root=root)

    yaml_path = spark_config_path or (root / "configs" / "spark.yaml")
    raw = _parse_yaml(yaml_path) if yaml_path.exists() else {}
    spark_raw = raw.get("spark", raw)

    output_root_raw = Path(str(spark_raw.get("output_root", "data/spark")))
    output_root = output_root_raw if output_root_raw.is_absolute() else (root / output_root_raw)

    env_partitions = os.environ.get("URBANFLOW_SPARK_SHUFFLE_PARTITIONS")
    shuffle_partitions = int(
        env_partitions if env_partitions is not None else spark_raw.get("shuffle_partitions", 8)
    )

    return SparkConfig(
        output_root=output_root,
        shuffle_partitions=shuffle_partitions,
        base=base,
    )
