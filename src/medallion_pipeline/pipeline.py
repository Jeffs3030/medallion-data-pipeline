"""End-to-end medallion pipeline orchestration."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from medallion_pipeline.bronze import BronzeIngestion
from medallion_pipeline.config import PipelineConfig, load_config
from medallion_pipeline.gold import GoldTransformer
from medallion_pipeline.logging_utils import get_logger
from medallion_pipeline.silver import SilverTransformer

logger = get_logger(__name__)


class MedallionPipeline:
    """Run Bronze, Silver, and Gold pipeline stages."""

    def __init__(
        self,
        spark: Any,
        dbutils: Any,
        config: PipelineConfig | None = None,
        config_path: str | Path = "config/config.yaml",
    ) -> None:
        self.spark = spark
        self.dbutils = dbutils
        self.config = config or load_config(config_path)

    def run_bronze(self) -> None:
        """Run the Bronze ingestion stage."""
        BronzeIngestion(self.spark, self.dbutils, self.config).run()

    def run_silver(self) -> None:
        """Run the Silver transformation stage."""
        SilverTransformer(self.spark, self.dbutils, self.config).run()

    def run_gold(self) -> None:
        """Run the Gold transformation stage."""
        GoldTransformer(self.spark, self.config).run()

    def run_all(self) -> None:
        """Run all pipeline stages in order."""
        logger.info("Starting medallion pipeline")
        self.run_bronze()
        self.run_silver()
        self.run_gold()
        logger.info("Medallion pipeline completed")
