from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from test.contract_guard import (
    eligibility_check_stub,
    evaluate_compliance_tension,
    load_contract,
    validate_script_version,
)


def main() -> int:
    contract_path = ROOT / "contract.yml"
    contract = load_contract(contract_path)

    target_line = str(contract.get("script_line_target", ""))
    # Replace placeholder y/x letters with digits only for format syntax check
    sample_ver = target_line.replace("y", "0").replace("x", "0")
    script_fmt_ok = validate_script_version(sample_ver)

    report = evaluate_compliance_tension(
        contract,
        hardcode_hits=0,
        unverified_mark_bump=False,
        reverse_polarity_check_passed=True,
    )
    stub = eligibility_check_stub(
        domain_id="ds0p",
        polarity="hybrid_pressure",
        target_class=report.class_name,
    )

    print(f"contract_path: {contract_path}")
    print(f"ssot: {contract.get('ssot')} | class: {report.class_name} | type: {report.type_name}")
    print(f"schema_version: {contract.get('schema_version')} | script_line_target: {target_line} (shape_ok={script_fmt_ok})")
    print(f"tension_state: {report.tension_state} | tension_score: {report.tension_score}")
    print(f"violations: {report.violations}")
    print(f"notes: {report.notes}")
    print(f"eligibility_stub: {stub}")

    return 0 if report.tension_state != "blocked" and not report.violations else 1


if __name__ == "__main__":
    raise SystemExit(main())