from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

VALID_TYPES_BY_CLASS: dict[str, set[str]] = {
    "prod": {"core", "ops"},
    "poc": {"spike", "play"},
}

SCRIPT_VER_RE = re.compile(r"^\d+\.\d+\.\d+\.\d+$")
SCHEMA_VER_RE = re.compile(r"^v\d+$")


@dataclass
class TensionReport:
    class_name: str
    type_name: str
    tension_score: float
    tension_state: str  # aligned | elevated | blocked
    violations: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


def validate_script_version(version: str) -> bool:
    return bool(SCRIPT_VER_RE.match(version.strip()))


def validate_schema_version(version: str) -> bool:
    return bool(SCHEMA_VER_RE.match(version.strip()))


def validate_class_type(class_name: str, type_name: str) -> tuple[bool, str]:
    allowed = VALID_TYPES_BY_CLASS.get(class_name)
    if allowed is None:
        return False, f"Unknown class '{class_name}' (expected one of {sorted(VALID_TYPES_BY_CLASS)})"
    if type_name not in allowed:
        return False, f"Invalid type '{type_name}' for class '{class_name}' (allowed: {sorted(allowed)})"
    return True, "ok"


def evaluate_compliance_tension(
    contract: dict[str, Any],
    *,
    hardcode_hits: int = 0,
    unverified_mark_bump: bool = False,
    reverse_polarity_check_passed: bool = True,
) -> TensionReport:
    class_name = str(contract.get("class", "")).strip()
    type_name = str(contract.get("type", "")).strip()
    schema_ver = str(contract.get("schema_version", "")).strip()

    violations: list[str] = []
    notes: list[str] = []
    score = 0.0

    ok_ct, msg_ct = validate_class_type(class_name, type_name)
    if not ok_ct:
        violations.append(msg_ct)
        score += 0.6

    if not validate_schema_version(schema_ver):
        violations.append(f"Invalid schema_version '{schema_ver}' (expected vN, e.g., v1)")
        score += 0.3

    if class_name == "prod" and hardcode_hits > 0:
        violations.append(f"Production forbids hardcoded paths/literals (found {hardcode_hits})")
        score += min(0.5, 0.25 * hardcode_hits)
    elif class_name == "poc" and hardcode_hits > 0:
        notes.append(f"PoC local fixture/CWD tolerance noted ({hardcode_hits} local path/fixture note(s))")
        score += 0.05

    if unverified_mark_bump:
        violations.append("Script mark/maturity advance without verified load-bearing or orchestrator check")
        score += 0.4

    if not reverse_polarity_check_passed:
        violations.append("Reverse/opposite polarity guard check failed")
        score += 0.4

    score = round(min(1.0, score), 3)
    if violations or score >= 0.5:
        state = "blocked"
    elif score > 0.0:
        state = "elevated"
    else:
        state = "aligned"

    return TensionReport(
        class_name=class_name,
        type_name=type_name,
        tension_score=score,
        tension_state=state,
        violations=violations,
        notes=notes,
    )


def eligibility_check_stub(domain_id: str, polarity: str, target_class: str) -> dict[str, Any]:
    """Stubbed eligibility check (deferred). Returns explicit deferred status rather than blocking PoC."""
    return {
        "domain_id": domain_id,
        "polarity": polarity,
        "target_class": target_class,
        "status": "stubbed_deferred",
        "eligible": None,
        "reason": "Full eligibility suite deferred; governed by manifesto promotion protocol.",
    }


def load_contract(contract_path: Path) -> dict[str, Any]:
    data = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"Contract at {contract_path} must be a YAML mapping")
    return data