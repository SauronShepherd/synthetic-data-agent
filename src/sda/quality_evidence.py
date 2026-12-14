"""Bounded receipts that SDA 14 can compose without re-running prior detectors.

The preceding SDA articles already produce evidence for profiles, patterns,
relationships, topology, and controlled noise.  SDA 14 gives those outputs a
small common envelope so a quality report can carry them without flattening
them into a universal score or copying raw rows.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from math import isfinite
from typing import Any

from sda.artifacts.fingerprint import fingerprint

SUPPORTED_DOMAINS = frozenset(
    {
        "profile",
        "distribution",
        "nulls",
        "business_rules",
        "relationships",
        "joins",
        "topology",
        "noise",
        "privacy",
    }
)

_DOMAIN_ALIASES = {
    "profiles": "profile",
    "distributions": "distribution",
    "rules": "business_rules",
    "business_rule": "business_rules",
    "relationship": "relationships",
    "join": "joins",
}
_STATUSES = frozenset({"PASS", "WARN", "FAIL"})


class QualityEvidenceError(ValueError):
    """Raised when a supporting receipt is incomplete or unsafe to compose."""


@dataclass(frozen=True, slots=True)
class QualityEvidenceReceipt:
    """A raw-value-free receipt from one bounded SDA evidence domain."""

    domain: str
    receipt_id: str
    status: str
    evidence_fingerprint: str
    source: str
    hard_gate: bool = False
    summary: str = ""
    metrics: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        if self.domain not in SUPPORTED_DOMAINS:
            raise QualityEvidenceError(f"unsupported supporting evidence domain: {self.domain}")
        if self.status not in _STATUSES:
            raise QualityEvidenceError(f"unsupported supporting evidence status: {self.status}")
        for field_name in ("receipt_id", "evidence_fingerprint", "source"):
            if not getattr(self, field_name).strip():
                raise QualityEvidenceError(f"supporting evidence {field_name} is required")
        if not isinstance(self.hard_gate, bool):
            raise QualityEvidenceError("supporting evidence hard_gate must be boolean")
        object.__setattr__(self, "metrics", dict(self.metrics or {}))

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain": self.domain,
            "receipt_id": self.receipt_id,
            "status": self.status,
            "evidence_fingerprint": self.evidence_fingerprint,
            "source": self.source,
            "hard_gate": self.hard_gate,
            "summary": self.summary,
            "metrics": dict(self.metrics or {}),
        }


def _text(value: Any, *, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise QualityEvidenceError(f"supporting evidence {field_name} is required")
    return value.strip()


def _alias_text(raw: Mapping[str, Any], names: tuple[str, ...], *, field_name: str) -> str:
    for name in names:
        if name in raw and raw[name] is not None:
            return _text(raw[name], field_name=field_name)
    raise QualityEvidenceError(f"supporting evidence {field_name} is required")


def _metrics(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise QualityEvidenceError("supporting evidence metrics must be an object")
    result: dict[str, Any] = {}
    for key, metric in value.items():
        if not isinstance(key, str) or not key.strip():
            raise QualityEvidenceError("supporting evidence metric names must be non-empty strings")
        if not isinstance(metric, (str, int, float, bool)) and metric is not None:
            raise QualityEvidenceError("supporting evidence metrics must be scalar values")
        if isinstance(metric, float) and not isfinite(metric):
            raise QualityEvidenceError("supporting evidence metrics must be finite")
        result[key] = metric
    return result


def normalize_receipts(
    receipts: Sequence[Mapping[str, Any]] | None,
) -> tuple[QualityEvidenceReceipt, ...]:
    """Validate and canonicalize receipts supplied by preceding SDA stages."""
    normalized: list[QualityEvidenceReceipt] = []
    seen_ids: set[str] = set()
    for index, raw in enumerate(receipts or ()):
        if not isinstance(raw, Mapping):
            raise QualityEvidenceError(f"supporting evidence receipt {index} must be an object")
        raw_domain = _alias_text(raw, ("domain", "evidence_domain"), field_name="domain")
        domain_token = raw_domain.lower().replace("-", "_").replace(" ", "_")
        domain = _DOMAIN_ALIASES.get(domain_token, domain_token)
        receipt_id = _alias_text(
            raw,
            ("receipt_id", "evidence_id", "artifact_id", "analysis_id"),
            field_name="receipt_id",
        )
        if receipt_id in seen_ids:
            raise QualityEvidenceError(f"duplicate supporting evidence receipt: {receipt_id}")
        seen_ids.add(receipt_id)
        status = _alias_text(raw, ("status",), field_name="status").upper()
        evidence_fingerprint = _alias_text(
            raw,
            ("evidence_fingerprint", "fingerprint", "output_fingerprint"),
            field_name="evidence_fingerprint",
        )
        source = _alias_text(
            raw,
            ("source", "source_table", "table"),
            field_name="source",
        )
        hard_gate = raw.get("hard_gate", False)
        if not isinstance(hard_gate, bool):
            raise QualityEvidenceError("supporting evidence hard_gate must be boolean")
        summary = raw.get("summary", "")
        if not isinstance(summary, str):
            raise QualityEvidenceError("supporting evidence summary must be a string")
        normalized.append(
            QualityEvidenceReceipt(
                domain=domain,
                receipt_id=receipt_id,
                status=status,
                evidence_fingerprint=evidence_fingerprint,
                source=source,
                hard_gate=hard_gate,
                summary=summary,
                metrics=_metrics(raw.get("metrics")),
            )
        )
    return tuple(sorted(normalized, key=lambda receipt: (receipt.domain, receipt.receipt_id)))


def compose_supporting_evidence(
    receipts: Sequence[Mapping[str, Any]] | None,
) -> dict[str, Any]:
    """Return a deterministic, raw-value-free summary for a quality report."""
    normalized = normalize_receipts(receipts)
    serialized = [receipt.to_dict() for receipt in normalized]
    hard_failures = [
        receipt.receipt_id
        for receipt in normalized
        if receipt.hard_gate and receipt.status != "PASS"
    ]
    soft_warnings = [
        receipt.receipt_id
        for receipt in normalized
        if not receipt.hard_gate and receipt.status != "PASS"
    ]
    return {
        "receipt_count": len(normalized),
        "not_evaluated": not normalized,
        "domains": sorted({receipt.domain for receipt in normalized}),
        "missing_domains": sorted(SUPPORTED_DOMAINS - {receipt.domain for receipt in normalized}),
        "hard_failures": hard_failures,
        "soft_warnings": soft_warnings,
        "receipts": serialized,
        "evidence_fingerprint": fingerprint(serialized),
    }
