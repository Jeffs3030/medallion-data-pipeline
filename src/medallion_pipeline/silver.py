"""Silver-layer transformations for standardized Delta tables."""

from __future__ import annotations

from typing import Any

from medallion_pipeline.config import PipelineConfig
from medallion_pipeline.logging_utils import get_logger
from medallion_pipeline.spark_utils import get_sql_password, read_jdbc_table

logger = get_logger(__name__)


class SilverTransformer:
    """Transform Bronze tables into standardized Silver tables."""

    def __init__(self, spark: Any, dbutils: Any, config: PipelineConfig) -> None:
        self.spark = spark
        self.dbutils = dbutils
        self.config = config
        self.password = get_sql_password(dbutils, config)

    def get_ingestion_jobs(self) -> list[dict[str, Any]]:
        """Read metadata rows used to identify Bronze tables."""
        jobs_df = read_jdbc_table(
            spark=self.spark,
            config=self.config,
            password=self.password,
            dbtable=self.config.source.ingestion_job_table,
        )
        return [row.asDict() for row in jobs_df.collect()]

    def transform_table(self, source_table_name: str) -> None:
        """Create a Silver table from one Bronze table.

        Adds standard metadata fields:
        - creation_date: processing timestamp
        - source_name: configured source label
        - uuid: generated record identifier
        """
        schema = self.config.target.default_schema
        bronze_table = f"{schema}.{source_table_name}_{self.config.target.bronze_suffix}"
        silver_table = f"{schema}.{source_table_name}_{self.config.target.silver_suffix}"

        logger.info("Transforming %s into %s", bronze_table, silver_table)
        df = self.spark.sql(
            f"""
            SELECT
                b.*,
                current_timestamp() AS creation_date,
                '{self.config.app.source_name}' AS source_name,
                uuid() AS uuid
            FROM {bronze_table} b
            """
        )

        df.write.format("delta") \
            .mode(self.config.runtime.write_mode) \
            .option("txnAppId", self.config.app.id) \
            .option("txnVersion", self.config.app.version) \
            .saveAsTable(silver_table)

    def run(self) -> None:
        """Execute the Silver transformation process."""
        jobs = self.get_ingestion_jobs()
        if not jobs:
            logger.warning("No ingestion jobs found. Silver layer skipped.")
            return

        for job in jobs:
            self.transform_table(job["source_table_name"])

        logger.info("Silver layer completed successfully")
