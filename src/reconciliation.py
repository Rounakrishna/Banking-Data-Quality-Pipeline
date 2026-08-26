"""
Reconciliation.

Source count will never equal target count once null checks, dedup, and
business rules run — that's expected. What matters is that the difference
is fully EXPLAINABLE:

    source_count == target_count + sum(every reject_count by reason_code)

If that equation doesn't hold, records were lost somewhere in the pipeline
without being quarantined and reason-coded — that's a real defect (a bad
join, a filter condition with a logic bug) and the run should fail loudly
rather than let silent data loss reach the curated layer.
"""

import json
from dataclasses import dataclass, field


@dataclass
class ReconciliationReport:
    source_count: int
    target_count: int
    reject_counts: dict = field(default_factory=dict)  # reason_code -> count

    @property
    def total_rejects(self) -> int:
        return sum(self.reject_counts.values())

    @property
    def is_balanced(self) -> bool:
        return self.source_count == self.target_count + self.total_rejects

    def to_dict(self) -> dict:
        return {
            "source_count": self.source_count,
            "target_count": self.target_count,
            "reject_counts": self.reject_counts,
            "total_rejects": self.total_rejects,
            "is_balanced": self.is_balanced,
            "unexplained_difference": self.source_count - self.target_count - self.total_rejects,
        }

    def write(self, path: str) -> None:
        with open(path, "w") as f:
            json.dump(self.to_dict(), f, indent=2)

    def assert_balanced(self) -> None:
        if not self.is_balanced:
            raise AssertionError(
                f"Reconciliation FAILED — {self.source_count} source rows, "
                f"{self.target_count} target + {self.total_rejects} rejects = "
                f"{self.target_count + self.total_rejects}. "
                f"{self.source_count - self.target_count - self.total_rejects} rows unaccounted for."
            )
