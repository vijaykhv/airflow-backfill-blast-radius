-- Cross-warehouse partition write manifest for backfill safety checks
CREATE TABLE IF NOT EXISTS pipeline_partition_writes (
    dag_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    target_dataset TEXT NOT NULL,
    write_mode TEXT NOT NULL,
    partition_grain TEXT NOT NULL,
    downstream_consumers INT NOT NULL
);
