from dataclasses import dataclass, field
from typing import Any, Literal

EstimatorKind = Literal["ema", "med", "raw"]
AdsrPhase = Literal["idle", "attack", "decay", "sustain", "release"]


@dataclass(frozen=True)
class SamplePoint:
    tick: int
    ts: str
    value: float
    gap_before: int = 0


@dataclass(frozen=True)
class AdsrInput:
    series: list[SamplePoint]
    estimator: EstimatorKind
    baseline_ref: float
    cadence_sec: int = 28800  # 8h default
    source_id: str = ""
    window_id: str = ""
    sample_count: int | None = None
    extra_meta: dict[str, Any] = field(default_factory=dict)


def compute_adsr(
    envelope_in: AdsrInput,
    *,
    dry_run: bool = True,
    lease_epoch: int | None = None,
) -> dict[str, Any]:
    """Compute mode-agnostic ADSR envelope metrics from a preformatted series."""
    ...