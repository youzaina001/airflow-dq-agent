"""Lineage for the warehouse: contract-derived FK edges plus optional registered pipeline edges.

Foreign-key lineage is derived from TABLE_CONTRACTS at read time, so adopter
registries get correct neighbors without registering edges. Registered pipeline
edges (for example the demo staging-to-warehouse edges) are appended on top and
are the only edges a bare core import does not have.
"""

from __future__ import annotations

from collections.abc import Sequence

from pydantic import BaseModel, Field

from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS


class LineageEdge(BaseModel):
    source: str
    target: str
    kind: str = "fk"
    note: str = ""


class LineageGraph(BaseModel):
    edges: list[LineageEdge] = Field(default_factory=list)

    def upstream(self, table: str) -> list[str]:
        key = table.split(".")[-1]
        return list(dict.fromkeys(e.source for e in self.edges if e.target == key))

    def downstream(self, table: str) -> list[str]:
        key = table.split(".")[-1]
        return list(dict.fromkeys(e.target for e in self.edges if e.source == key))

    def neighbors(self, table: str) -> dict[str, list[str]]:
        return {"upstream": self.upstream(table), "downstream": self.downstream(table)}


LINEAGE = LineageGraph()


def register_lineage_edges(edges: Sequence[LineageEdge]) -> None:
    """Append registered edges that are not already present, preserving order."""
    for edge in edges:
        if edge not in LINEAGE.edges:
            LINEAGE.edges.append(edge)


def clear_lineage() -> None:
    """Drop all registered pipeline edges; contract-derived FK edges remain."""
    LINEAGE.edges.clear()


def _contract_fk_edges() -> list[LineageEdge]:
    edges: list[LineageEdge] = []
    for contract in TABLE_CONTRACTS.values():
        for _column, ref_table, _ref_column in contract.foreign_keys:
            edges.append(
                LineageEdge(
                    source=ref_table.split(".")[-1],
                    target=contract.table.split(".")[-1],
                    kind="fk",
                )
            )
    return edges


def get_lineage(table: str) -> dict[str, list[str]]:
    return LineageGraph(edges=[*LINEAGE.edges, *_contract_fk_edges()]).neighbors(table)
