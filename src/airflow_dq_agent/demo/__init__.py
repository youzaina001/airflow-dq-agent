"""Optional synthetic warehouse used by the CLI demo, DAG, and tests."""

from __future__ import annotations

from pathlib import Path

from airflow_dq_agent.demo.fixtures import green_report, seeded_failure_report
from airflow_dq_agent.demo.seed import seed_warehouse
from airflow_dq_agent.lineage.graph import LineageEdge, register_lineage_edges
from airflow_dq_agent.load import load_registry

_REGISTRY = Path(__file__).with_name("registry.yaml")
_loaded = False

_DEMO_PIPELINE_EDGES = [
    LineageEdge(source="stg_shop_orders", target="fact_orders", kind="pipeline"),
    LineageEdge(source="stg_shop_items", target="fact_order_items", kind="pipeline"),
    LineageEdge(source="stg_subjects", target="dim_patient", kind="pipeline"),
]


def register_demo() -> None:
    """Load the synthetic table contracts and check specs once per process."""
    global _loaded
    if _loaded:
        return
    load_registry(_REGISTRY)
    register_lineage_edges(_DEMO_PIPELINE_EDGES)
    _loaded = True


__all__ = ["green_report", "register_demo", "seed_warehouse", "seeded_failure_report"]
