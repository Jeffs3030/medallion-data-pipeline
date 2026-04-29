from medallion_pipeline.config import AppConfig, PipelineConfig, RuntimeConfig, SourceConfig, TargetConfig
from medallion_pipeline.gold import GoldTransformer


class FakeSpark:
    pass


def make_config():
    return PipelineConfig(
        environment="test",
        source=SourceConfig(
            jdbc_url="jdbc:test",
            driver="driver",
            user="user",
            password_secret_scope="scope",
            password_secret_key="key",
            ingestion_job_table="ingestion_jobs",
        ),
        target=TargetConfig(
            default_schema="edt",
            bronze_suffix="bronze",
            silver_suffix="silver",
            gold_suffix="gold",
        ),
        app=AppConfig(id="app", version=1, source_name="source"),
        runtime=RuntimeConfig(notebook_timeout_seconds=200, write_mode="overwrite"),
    )


def test_gold_queries_include_expected_tables():
    transformer = GoldTransformer(FakeSpark(), make_config())
    table_names = {query.table_name for query in transformer.queries()}

    assert "edt.salary_region_gold" in table_names
    assert "edt.employee_merged_gold" in table_names
    assert "edt.employee_salary_exception_gold" in table_names
    assert "edt.employee_hire_date_years_gold" in table_names
    assert "edt.employee_dependents_gold" in table_names


def test_manager_join_uses_employee_manager_id():
    transformer = GoldTransformer(FakeSpark(), make_config())
    merged_query = next(q for q in transformer.queries() if q.table_name == "edt.employee_merged_gold")

    assert "m.employee_id = e.manager_id" in merged_query.sql
