"""Shared Spark helper functions."""

from __future__ import annotations

from typing import Any

from medallion_pipeline.config import PipelineConfig


def get_sql_password(dbutils: Any, config: PipelineConfig) -> str:
    """Read SQL password from a Databricks secret scope."""
    return dbutils.secrets.get(
        scope=config.source.password_secret_scope,
        key=config.source.password_secret_key,
    )


def jdbc_reader_options(config: PipelineConfig, password: str, dbtable: str) -> dict[str, str]:
    """Build Spark JDBC read options for SQL Server."""
    return {
        "url": config.source.jdbc_url,
        "dbtable": dbtable,
        "user": config.source.user,
        "password": password,
        "driver": config.source.driver,
    }


def read_jdbc_table(spark: Any, config: PipelineConfig, password: str, dbtable: str) -> Any:
    """Read a JDBC table into a Spark DataFrame."""
    reader = spark.read.format("jdbc")
    for key, value in jdbc_reader_options(config, password, dbtable).items():
        reader = reader.option(key, value)
    return reader.load()


def create_schema_if_not_exists(spark: Any, schema_name: str) -> None:
    """Create a Databricks schema if it does not already exist."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
