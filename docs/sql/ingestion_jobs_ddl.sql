-- Example metadata table used to drive Bronze ingestion.
-- Adjust schema and data types for your Azure SQL environment.

CREATE TABLE dbo.ingestion_jobs (
    ingestion_job_id INT IDENTITY(1,1) PRIMARY KEY,
    source_schema_name NVARCHAR(128) NOT NULL,
    source_table_name NVARCHAR(128) NOT NULL,
    dest_schema_name NVARCHAR(128) NOT NULL,
    dest_table_name NVARCHAR(128) NOT NULL,
    is_active BIT NOT NULL DEFAULT 1,
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at DATETIME2 NULL
);

-- Example records
INSERT INTO dbo.ingestion_jobs (
    source_schema_name,
    source_table_name,
    dest_schema_name,
    dest_table_name
)
VALUES
    ('dbo', 'countries', 'edt', 'countries_bronze'),
    ('dbo', 'regions', 'edt', 'regions_bronze'),
    ('dbo', 'locations', 'edt', 'locations_bronze'),
    ('dbo', 'jobs', 'edt', 'jobs_bronze'),
    ('dbo', 'departments', 'edt', 'departments_bronze'),
    ('dbo', 'employees', 'edt', 'employees_bronze'),
    ('dbo', 'dependents', 'edt', 'dependents_bronze');
