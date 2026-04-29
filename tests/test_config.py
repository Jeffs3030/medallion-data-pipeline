from pathlib import Path

from medallion_pipeline.config import load_config


def test_load_config_example():
    config_path = Path(__file__).resolve().parents[1] / "config" / "config.example.yaml"
    config = load_config(config_path)

    assert config.environment == "dev"
    assert config.source.ingestion_job_table == "ingestion_jobs"
    assert config.target.default_schema == "edt"
    assert config.app.id == "edt_app"
