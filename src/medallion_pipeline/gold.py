"""Gold-layer analytics transformations."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from medallion_pipeline.config import PipelineConfig
from medallion_pipeline.logging_utils import get_logger

logger = get_logger(__name__)


@dataclass(frozen=True)
class GoldQuery:
    """Represents a Gold table and the SQL used to create it."""

    table_name: str
    sql: str


class GoldTransformer:
    """Create curated Gold analytics tables from Silver tables."""

    def __init__(self, spark: Any, config: PipelineConfig) -> None:
        self.spark = spark
        self.config = config
        self.schema = config.target.default_schema
        self.layer = config.target.gold_suffix

    def queries(self) -> list[GoldQuery]:
        """Return all Gold-layer SQL transformations."""
        s = self.schema
        layer = self.layer
        return [
            GoldQuery(
                table_name=f"{s}.salary_region_{layer}",
                sql=f"""
                    SELECT
                        r.region_id,
                        r.region_name,
                        avg(e.salary) AS average_salary,
                        max(e.salary) AS max_salary,
                        count(*) AS num_employees
                    FROM {s}.employees_silver e
                    LEFT JOIN {s}.departments_silver d ON d.department_id = e.department_id
                    LEFT JOIN {s}.locations_silver l ON l.location_id = d.location_id
                    LEFT JOIN {s}.countries_silver c ON c.country_id = l.country_id
                    LEFT JOIN {s}.regions_silver r ON r.region_id = c.region_id
                    GROUP BY r.region_id, r.region_name
                """,
            ),
            GoldQuery(
                table_name=f"{s}.employee_merged_{layer}",
                sql=f"""
                    SELECT
                        e.employee_id,
                        e.first_name,
                        e.last_name,
                        e.email,
                        e.phone_number,
                        e.hire_date,
                        e.job_id,
                        j.min_salary AS job_min_salary,
                        j.max_salary AS job_max_salary,
                        e.salary,
                        e.department_id,
                        d.department_name,
                        d.location_id,
                        l.street_address,
                        l.postal_code,
                        l.city,
                        l.state_province,
                        l.country_id,
                        c.country_name,
                        c.region_id,
                        r.region_name,
                        e.manager_id,
                        m.first_name AS manager_first_name,
                        m.last_name AS manager_last_name,
                        m.email AS manager_email,
                        m.phone_number AS manager_phone_number,
                        m.hire_date AS manager_hire_date,
                        m.job_id AS manager_job_id,
                        mj.min_salary AS manager_job_min_salary,
                        mj.max_salary AS manager_job_max_salary,
                        m.salary AS manager_salary,
                        m.department_id AS manager_department_id,
                        md.department_name AS manager_department_name,
                        md.location_id AS manager_department_location_id,
                        ml.street_address AS manager_department_location_street_address,
                        ml.postal_code AS manager_department_location_postal_code,
                        ml.city AS manager_department_location_city,
                        ml.state_province AS manager_department_location_state_province,
                        ml.country_id AS manager_department_location_country_id,
                        mc.country_name AS manager_department_location_country_name,
                        mc.region_id AS manager_department_location_region_id,
                        mr.region_name AS manager_department_location_region_name
                    FROM {s}.employees_silver e
                    LEFT JOIN {s}.employees_silver m ON m.employee_id = e.manager_id
                    LEFT JOIN {s}.jobs_silver j ON e.job_id = j.job_id
                    LEFT JOIN {s}.jobs_silver mj ON m.job_id = mj.job_id
                    LEFT JOIN {s}.departments_silver d ON d.department_id = e.department_id
                    LEFT JOIN {s}.departments_silver md ON m.department_id = md.department_id
                    LEFT JOIN {s}.locations_silver l ON l.location_id = d.location_id
                    LEFT JOIN {s}.locations_silver ml ON ml.location_id = md.location_id
                    LEFT JOIN {s}.countries_silver c ON c.country_id = l.country_id
                    LEFT JOIN {s}.countries_silver mc ON mc.country_id = ml.country_id
                    LEFT JOIN {s}.regions_silver r ON r.region_id = c.region_id
                    LEFT JOIN {s}.regions_silver mr ON mr.region_id = mc.region_id
                """,
            ),
            GoldQuery(
                table_name=f"{s}.employee_salary_exception_{layer}",
                sql=f"""
                    SELECT
                        e.employee_id,
                        e.first_name,
                        e.last_name,
                        e.salary,
                        j.min_salary,
                        j.max_salary
                    FROM {s}.employees_silver e
                    LEFT JOIN {s}.jobs_silver j ON e.job_id = j.job_id
                    WHERE e.salary < j.min_salary OR e.salary > j.max_salary
                """,
            ),
            GoldQuery(
                table_name=f"{s}.employee_hire_date_years_{layer}",
                sql=f"""
                    SELECT
                        extract(YEAR FROM e.hire_date) AS hire_year,
                        count(*) AS num_employees
                    FROM {s}.employees_silver e
                    GROUP BY extract(YEAR FROM e.hire_date)
                    ORDER BY hire_year
                """,
            ),
            GoldQuery(
                table_name=f"{s}.employee_dependents_{layer}",
                sql=f"""
                    SELECT
                        e.employee_id,
                        e.first_name,
                        e.last_name,
                        count(d.employee_id) AS num_dependents
                    FROM {s}.employees_silver e
                    LEFT JOIN {s}.dependents_silver d ON e.employee_id = d.employee_id
                    GROUP BY e.employee_id, e.first_name, e.last_name
                    ORDER BY e.last_name, e.first_name
                """,
            ),
        ]

    def run(self) -> None:
        """Create all Gold Delta tables."""
        for query in self.queries():
            logger.info("Creating Gold table %s", query.table_name)
            df = self.spark.sql(query.sql)
            df.write.format("delta").mode(self.config.runtime.write_mode).saveAsTable(
                query.table_name
            )

        logger.info("Gold layer completed successfully")
