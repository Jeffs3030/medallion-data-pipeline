"""Bronze-layer ingestion from Azure SQL into Delta Lake."""

from __future__ import annotations

from typing import Any

from medallion_pipeline.config import PipelineConfig
from medallion_pipeline.logging_utils import get_logger
from medallion_pipeline.spark_utils import (
    create_schema_if_not_exists,
    get_sql_password,
    read_jdbc_table,
)

logger = get_logger(__name__)


class BronzeIngestion:
    """Load raw source tables from Azure SQL into Bronze Delta tables."""

    def __init__(self, spark: Any, dbutils: Any, config: PipelineConfig) -> None:
        self.spark = spark
        self.dbutils = dbutils
        self.config = config
        self.password = get_sql_password(dbutils, config)

    def get_ingestion_jobs(self) -> Any:
        """Read ingestion metadata from the source SQL metadata table."""
        logger.info("Reading ingestion jobs from %s", self.config.source.ingestion_job_table)
        return read_jdbc_table(
            spark=self.spark,
            config=self.config,
            password=self.password,
            dbtable=self.config.source.ingestion_job_table,
        )

    def save_table(self, job: dict[str, Any]) -> None:
        """Load one source table and write it as a Delta table."""
        source_table = job["source_table_name"]
        destination_schema = job["dest_schema_name"]
        destination_table = job["dest_table_name"]
        full_destination_name = f"{destination_schema}.{destination_table}"

        logger.info("Loading source table %s", source_table)
        source_df = read_jdbc_table(
            spark=self.spark,
            config=self.config,
            password=self.password,
            dbtable=source_table,
        )

        create_schema_if_not_exists(self.spark, destination_schema)

        logger.info("Writing Bronze Delta table %s", full_destination_name)
        source_df.write.mode(self.config.runtime.write_mode).format("delta").saveAsTable(
            full_destination_name
        )

    def run(self) -> None:
        """Execute the full Bronze ingestion process."""
        ingestion_jobs_df = self.get_ingestion_jobs()

        # For small metadata tables, collecting jobs to the driver is acceptable.
        # Avoid collecting source data; only metadata rows should be collected here.
        jobs = [row.asDict() for row in ingestion_jobs_df.collect()]

        if not jobs:
            logger.warning("No ingestion jobs found. Bronze layer skipped.")
            return

        for job in jobs:
            self.save_table(job)

        logger.info("Bronze layer completed successfully")
