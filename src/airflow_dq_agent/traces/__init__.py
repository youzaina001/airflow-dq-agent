"""Append-only local and optional Postgres audit traces."""

from airflow_dq_agent.traces.lineage import (
    candidate_proposal_event,
    quality_report_event,
    review_event,
)
from airflow_dq_agent.traces.repository import (
    InMemoryAuditRepository,
    PostgresAuditRepository,
)
from airflow_dq_agent.traces.writer import (
    AtomicAuditSink,
    AuditConflictError,
    AuditSink,
    AuditTrail,
    LineageAppender,
    MirrorOutcome,
    PostgresAuditSink,
    RecordedReport,
    append_event,
    audit_trail_for_settings,
    record_quality_report,
)

__all__ = [
    "AtomicAuditSink",
    "AuditConflictError",
    "AuditSink",
    "AuditTrail",
    "InMemoryAuditRepository",
    "LineageAppender",
    "MirrorOutcome",
    "PostgresAuditRepository",
    "PostgresAuditSink",
    "RecordedReport",
    "append_event",
    "audit_trail_for_settings",
    "candidate_proposal_event",
    "quality_report_event",
    "record_quality_report",
    "review_event",
]
