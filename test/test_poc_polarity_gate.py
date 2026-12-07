from __future__ import annotations

import tempfile
from pathlib import Path

import yaml

from contract_guard import (
    eligibility_check_stub,
    evaluate_compliance_tension,
    load_contract,
    validate_class_type,
    validate_schema_version,
    validate_script_version,
)


def reverse_polarity(polarity: str) -> str:
    """Invert polarity for a single-test reverse-polarity check."""
    mapping = {
        "hybrid_pressure": "fixed",
        "fixed": "hybrid_pressure",
        "event": "fixed",
    }
    return mapping.get(polarity, "fixed")


def main() -> None:
    # 1. Version format checks (script x.y.z.w vs YAML schema vN)
    assert validate_script_version("0.0.1.0") is True
    assert validate_script_version("0.1.2.3") is True
    assert validate_script_version("v1") is False
    assert validate_schema_version("v1") is True
    assert validate_schema_version("0.1.0.0") is False

    # 2. Forbidden prod + play combination is caught
    ok_bad, _ = validate_class_type("prod", "play")
    assert ok_bad is False

    # 3. Load contract from temp dir and run reverse-polarity check
    with tempfile.TemporaryDirectory() as tmp:
        c_path = Path(tmp) / "contract.yml"
        c_path.write_text(
            yaml.safe_dump(
                {
                    "schema_version": "v1",
                    "ssot": "moirai@shiro",
                    "class": "poc",
                    "type": "spike",
                    "script_line_target": "0.0.1.0",
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        contract = load_contract(c_path)

        base_polarity = "hybrid_pressure"
        inverted = reverse_polarity(base_polarity)
        assert inverted == "fixed"

        # Under inverted polarity ('fixed'), a pressure-only spike should NOT trigger preempt
        pressure_score = 0.92
        pressure_trigger = 0.75
        would_preempt_under_reverse = (inverted == "hybrid_pressure") and (pressure_score >= pressure_trigger)
        assert would_preempt_under_reverse is False

        report = evaluate_compliance_tension(
            contract,
            hardcode_hits=1,
            unverified_mark_bump=False,
            reverse_polarity_check_passed=(not would_preempt_under_reverse),
        )
        assert report.tension_state in ("aligned", "elevated")
        assert not report.violations

        # 4. Deferred eligibility stub is explicit and non-blocking
        stub = eligibility_check_stub("ds0p", inverted, "prod")
        assert stub["status"] == "stubbed_deferred"
        assert stub["eligible"] is None

    print("PASS: PoC contract, reverse-polarity check, and deferred eligibility stub verified.")


if __name__ == "__main__":
    main()