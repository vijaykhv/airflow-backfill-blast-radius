"""Cross-warehouse Airflow backfill idempotency and undeclared partition coupling engine."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .config import AuditPolicy


@dataclass(frozen=True)
class DagTask:
    dag_id: str
    task_id: str
    declared_downstream: tuple[str, ...]
    writes_dataset: str
    reads_datasets: tuple[str, ...]
    write_mode: str  # OVERWRITE, MERGE, APPEND


def build_enterprise_dag_manifest() -> list[DagTask]:
    """Construct multi-cloud AWS Glue + Databricks + ADF + Snowflake DAG graph."""
    return [
        DagTask("dag_s3_ingest", "glue_raw_orders", ("dbx_silver_orders",),
                "s3.raw_orders", (), "OVERWRITE"),
        DagTask("dag_s3_ingest", "dbx_silver_orders", ("sf_curated_orders",),
                "delta.silver_orders", ("s3.raw_orders",), "MERGE"),
        DagTask("dag_s3_ingest", "sf_curated_orders", (),
                "sf.curated_orders", ("delta.silver_orders",), "MERGE"),
        # Cross-DAG consumers with NO declared Airflow task edge!
        DagTask("dag_finance_bi", "sf_revenue_rollup", ("pbi_exec_refresh",),
                "sf.finance_revenue", ("sf.curated_orders",), "APPEND"),
        DagTask("dag_finance_bi", "pbi_exec_refresh", (),
                "pbi.exec_dataset", ("sf.finance_revenue",), "OVERWRITE"),
        DagTask("dag_risk_azure", "adf_risk_sync", ("synapse_risk_mart",),
                "adls.risk_orders", ("sf.curated_orders",), "APPEND"),
        DagTask("dag_risk_azure", "synapse_risk_mart", (),
                "synapse.risk_mart", ("adls.risk_orders",), "APPEND"),
        DagTask("dag_ml_features", "feature_store_build", (),
                "delta.ml_features", ("delta.silver_orders",), "OVERWRITE"),
    ]


def compute_backfill_blast_radius(
    tasks: list[DagTask],
    root_task_id: str,
    backfill_days: int = 7,
) -> dict[str, Any]:
    """Compare declared Airflow DAG downstream tasks vs true dataset-coupled blast radius."""
    if backfill_days <= 0:
        raise ValueError("backfill_days must be positive")
    by_id = {t.task_id: t for t in tasks}
    if root_task_id not in by_id:
        raise ValueError(f"unknown root_task_id: {root_task_id}")

    # 1. Declared Airflow edges only
    declared_hit: set[str] = set()
    queue = [root_task_id]
    while queue:
        cur = queue.pop(0)
        for nxt in by_id[cur].declared_downstream:
            if nxt not in declared_hit:
                declared_hit.add(nxt)
                queue.append(nxt)

    # 2. True dataset-lineage reachability across DAGs
    data_hit: set[str] = set()
    tainted_datasets = {by_id[root_task_id].writes_dataset}
    changed = True
    while changed:
        changed = False
        for t in tasks:
            if t.task_id == root_task_id or t.task_id in data_hit:
                continue
            if any(ds in tainted_datasets for ds in t.reads_datasets):
                data_hit.add(t.task_id)
                tainted_datasets.add(t.writes_dataset)
                changed = True

    undeclared_hits = sorted(data_hit - declared_hit)
    append_hazards = sorted(
        tid for tid in data_hit if by_id[tid].write_mode == "APPEND"
    )
    duplicated_partitions = len(append_hazards) * backfill_days
    return {
        "root_task": root_task_id,
        "backfill_days": backfill_days,
        "declared_downstream_count": len(declared_hit),
        "true_blast_radius_count": len(data_hit),
        "undeclared_cross_dag_hits": len(undeclared_hits),
        "undeclared_task_ids": undeclared_hits,
        "non_idempotent_append_tasks": len(append_hazards),
        "duplicated_partitions_created": duplicated_partitions,
    }


def run_full_audit(policy: AuditPolicy | None = None) -> dict[str, Any]:
    pol = policy or AuditPolicy()
    pol.validate()
    tasks = build_enterprise_dag_manifest()
    week_backfill = compute_backfill_blast_radius(tasks, "glue_raw_orders", backfill_days=7)
    month_backfill = compute_backfill_blast_radius(tasks, "glue_raw_orders", backfill_days=30)
    mid_backfill = compute_backfill_blast_radius(tasks, "sf_curated_orders", backfill_days=7)
    return {
        "headline_metric_name": "duplicated_partitions_created",
        "headline_metric_value": week_backfill["duplicated_partitions_created"],
        "uncomfortable_finding": (
            f"Airflow graph showed {week_backfill['declared_downstream_count']} downstream "
            f"tasks, missing {week_backfill['undeclared_cross_dag_hits']} cross-DAG "
            f"consumers and duplicating "
        f"{week_backfill['duplicated_partitions_created']} partitions."
        ),
        "seven_day_backfill": week_backfill,
        "thirty_day_backfill": month_backfill,
        "midstream_backfill": mid_backfill,
        "resolution_floor_pct": round(100.0 / len(tasks), 2),
    }
