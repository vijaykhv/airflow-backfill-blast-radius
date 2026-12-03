-- Flag non-idempotent APPEND tasks feeding downstream consumers
SELECT
    dag_id,
    task_id,
    target_dataset,
    write_mode,
    downstream_consumers
FROM pipeline_partition_writes
WHERE write_mode = 'APPEND'
  AND downstream_consumers > 0
ORDER BY downstream_consumers DESC;
