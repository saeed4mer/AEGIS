"""Structured findings and CLI renderers."""

from dataclasses import asdict, dataclass, field
from enum import StrEnum
import json

from .models import SnapshotRef


class Verdict(StrEnum):
    VERIFIED = "VERIFIED"
    INVALID = "INVALID"
    UNVERIFIABLE = "UNVERIFIABLE"
    SEARCH_INCOMPLETE = "SEARCH_INCOMPLETE"


@dataclass
class Finding:
    code: str
    table: str | None = None
    invoice_id: int | None = None
    line_number: int | None = None
    details: dict = field(default_factory=dict)


@dataclass
class Check:
    name: str
    status: str
    findings: list[Finding] = field(default_factory=list)

    @classmethod
    def assessed(cls, name, findings):
        return cls(name, "FAIL" if findings else "PASS", findings)


def snapshot_json(ref):
    data = asdict(ref)
    if type(ref.snapshot_id) is int:
        data["snapshot_id"] = str(ref.snapshot_id)
    return data


@dataclass
class Evaluation:
    version: int | None
    snapshots: dict[str, SnapshotRef]
    verdict: Verdict
    evidence: str
    checks: list[Check]
    evidence_source: str | None = None

    def to_dict(self):
        return {
            "version": self.version,
            "snapshots": {role: snapshot_json(ref) for role, ref in self.snapshots.items()},
            "verdict": self.verdict.value,
            "evidence": {"status": self.evidence, "source": self.evidence_source},
            "checks": [asdict(check) for check in self.checks],
        }


@dataclass
class Report:
    scenario: str
    verdict: Verdict
    inventory: dict
    candidates: list[Evaluation]
    observed: Evaluation | None
    selected: Evaluation | None
    verification_seconds: float
    recommendation: str
    search_note: str | None = None

    def to_dict(self):
        return {
            "schema_version": 1,
            "scenario": self.scenario,
            "verdict": self.verdict.value,
            "inventory": self.inventory,
            "candidates": [candidate.to_dict() for candidate in self.candidates],
            "observed_mix": self.observed.to_dict() if self.observed else None,
            "selected": self.selected.to_dict() if self.selected else None,
            "verification_seconds": self.verification_seconds,
            "recommendation": self.recommendation,
            "search_note": self.search_note,
            "release_status": "HELD",
            "recovery_seconds": None,
            "transaction_loss": None,
        }

    def to_json(self):
        return json.dumps(self.to_dict(), indent=2, allow_nan=False)

    def summary(self):
        version = f"V{self.selected.version}" if self.selected else "none"
        lines = [f"{self.scenario} | {self.verdict} | selected {version} | release HELD"]
        if self.observed:
            versions = "/".join(f"V{ref.version}" for ref in self.observed.snapshots.values())
            lines.append(f"  Observed {versions}: {self.observed.verdict}")
        for candidate in self.candidates:
            reasons = sorted({finding.code for check in candidate.checks for finding in check.findings})
            suffix = f" ({', '.join(reasons)})" if reasons else ""
            lines.append(f"  V{candidate.version}: {candidate.verdict}{suffix}")
        if self.search_note:
            lines.append(f"  {self.search_note}")
        lines.append(f"  {self.recommendation}")
        return "\n".join(lines)
