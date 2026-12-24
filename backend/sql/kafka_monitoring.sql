USE pipeline;

CREATE TABLE IF NOT EXISTS kafka_processing_metrics (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    topic VARCHAR(249) NOT NULL,
    partition_id INT NOT NULL,
    offset_id BIGINT UNSIGNED NOT NULL,
    product_id VARCHAR(128) NULL,
    status ENUM('success', 'failed', 'invalid') NOT NULL,
    processing_latency_ms DECIMAL(12, 3) NOT NULL DEFAULT 0,
    db_retries INT UNSIGNED NOT NULL DEFAULT 0,
    processed_at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uq_kafka_metric_message (
        topic,
        partition_id,
        offset_id
    ),
    KEY idx_kafka_metrics_processed_at (processed_at),
    KEY idx_kafka_metrics_status_time (status, processed_at)
) ENGINE=InnoDB;

SET @kafka_product_id_column_exists = (
    SELECT COUNT(*)
    FROM information_schema.columns
    WHERE table_schema = DATABASE()
      AND table_name = 'kafka_processing_metrics'
      AND column_name = 'product_id'
);
SET @kafka_schema_statement = IF(
    @kafka_product_id_column_exists = 0,
    'ALTER TABLE kafka_processing_metrics ADD COLUMN product_id VARCHAR(128) NULL',
    'SELECT 1'
);
PREPARE kafka_schema_statement FROM @kafka_schema_statement;
EXECUTE kafka_schema_statement;
DEALLOCATE PREPARE kafka_schema_statement;

SET @kafka_db_retries_column_exists = (
    SELECT COUNT(*)
    FROM information_schema.columns
    WHERE table_schema = DATABASE()
      AND table_name = 'kafka_processing_metrics'
      AND column_name = 'db_retries'
);
SET @kafka_schema_statement = IF(
    @kafka_db_retries_column_exists = 0,
    'ALTER TABLE kafka_processing_metrics ADD COLUMN db_retries INT UNSIGNED NOT NULL DEFAULT 0',
    'SELECT 1'
);
PREPARE kafka_schema_statement FROM @kafka_schema_statement;
EXECUTE kafka_schema_statement;
DEALLOCATE PREPARE kafka_schema_statement;

SET @kafka_metric_index_exists = (
    SELECT COUNT(*)
    FROM information_schema.statistics
    WHERE table_schema = DATABASE()
      AND table_name = 'kafka_processing_metrics'
      AND index_name = 'uq_kafka_metric_message'
);
SET @kafka_schema_statement = IF(
    @kafka_metric_index_exists = 0,
    'ALTER TABLE kafka_processing_metrics ADD UNIQUE KEY uq_kafka_metric_message (topic, partition_id, offset_id)',
    'SELECT 1'
);
PREPARE kafka_schema_statement FROM @kafka_schema_statement;
EXECUTE kafka_schema_statement;
DEALLOCATE PREPARE kafka_schema_statement;

SET @kafka_metric_time_index_exists = (
    SELECT COUNT(*)
    FROM information_schema.statistics
    WHERE table_schema = DATABASE()
      AND table_name = 'kafka_processing_metrics'
      AND index_name = 'idx_kafka_metrics_processed_at'
);
SET @kafka_schema_statement = IF(
    @kafka_metric_time_index_exists = 0,
    'ALTER TABLE kafka_processing_metrics ADD KEY idx_kafka_metrics_processed_at (processed_at)',
    'SELECT 1'
);
PREPARE kafka_schema_statement FROM @kafka_schema_statement;
EXECUTE kafka_schema_statement;
DEALLOCATE PREPARE kafka_schema_statement;

SET @kafka_metric_status_index_exists = (
    SELECT COUNT(*)
    FROM information_schema.statistics
    WHERE table_schema = DATABASE()
      AND table_name = 'kafka_processing_metrics'
      AND index_name = 'idx_kafka_metrics_status_time'
);
SET @kafka_schema_statement = IF(
    @kafka_metric_status_index_exists = 0,
    'ALTER TABLE kafka_processing_metrics ADD KEY idx_kafka_metrics_status_time (status, processed_at)',
    'SELECT 1'
);
PREPARE kafka_schema_statement FROM @kafka_schema_statement;
EXECUTE kafka_schema_statement;
DEALLOCATE PREPARE kafka_schema_statement;

CREATE TABLE IF NOT EXISTS kafka_errors (
    error_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    source_topic VARCHAR(249) NOT NULL,
    source_partition INT NOT NULL,
    source_offset BIGINT UNSIGNED NOT NULL,
    product_id VARCHAR(128) NULL,
    error_category VARCHAR(40) NOT NULL,
    error_message TEXT NOT NULL,
    occurred_at DATETIME(6) NOT NULL,
    PRIMARY KEY (error_id),
    UNIQUE KEY uq_kafka_error_message (
        source_topic,
        source_partition,
        source_offset,
        error_category
    ),
    KEY idx_kafka_errors_occurred_at (occurred_at),
    KEY idx_kafka_errors_category_time (error_category, occurred_at),
    KEY idx_kafka_errors_product_id (product_id)
) ENGINE=InnoDB;
