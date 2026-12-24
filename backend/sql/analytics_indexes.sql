USE pipeline;

SET @pipeline_runs_table_exists = (
    SELECT COUNT(*)
    FROM information_schema.tables
    WHERE table_schema = DATABASE()
      AND table_name = 'pipeline_runs'
);
SET @pipeline_runs_time_index_exists = (
    SELECT COUNT(*)
    FROM information_schema.statistics
    WHERE table_schema = DATABASE()
      AND table_name = 'pipeline_runs'
      AND index_name = 'idx_pipeline_runs_start_time'
);
SET @analytics_schema_statement = IF(
    @pipeline_runs_table_exists > 0
      AND @pipeline_runs_time_index_exists = 0,
    'ALTER TABLE pipeline_runs ADD INDEX idx_pipeline_runs_start_time (start_time)',
    'SELECT 1'
);
PREPARE analytics_schema_statement FROM @analytics_schema_statement;
EXECUTE analytics_schema_statement;
DEALLOCATE PREPARE analytics_schema_statement;
