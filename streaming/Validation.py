import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Tuple

from jsonschema import Draft202012Validator, FormatChecker

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_SCHEMA_PATH = BASE_DIR / "schemas" / "measurement_v1.json"
MAX_DELAY_SECONDS = int(os.getenv("MAX_EVENT_DELAY_SECONDS", "300"))


def load_schema(schema_path: Path = DEFAULT_SCHEMA_PATH) -> dict:
    with schema_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def parse_utc_timestamp(ts_str: str) -> datetime:
    if not isinstance(ts_str, str) or not ts_str:
        raise ValueError("timestamp_utc manquant ou invalide")
    normalized = ts_str.replace("Z", "+00:00")
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def validate_measurement(
    payload: Any,
    validator: Draft202012Validator,
    now_utc: datetime | None = None,
    max_delay_seconds: int = MAX_DELAY_SECONDS,
) -> Tuple[bool, list[str]]:
    errors: list[str] = []

    if not isinstance(payload, dict):
        return False, ["Le message doit être un objet JSON"]

    schema_errors = sorted(validator.iter_errors(payload), key=lambda e: list(e.path))
    for err in schema_errors:
        path = ".".join(str(p) for p in err.path) or "<racine>"
        errors.append(f"Schéma ({path}): {err.message}")

    if errors:
        return False, errors

    # Cohérence quality_flag et valeurs null
    q_flag = payload.get("quality_flag")
    temp = payload.get("temperature_c")
    if q_flag == "missing" and temp is not None:
        errors.append("quality_flag='missing' mais temperature_c n'est pas null")
    if q_flag == "ok" and temp is None:
        errors.append("quality_flag='ok' mais temperature_c est null")

    # Vérification du retard maximal (300 s par défaut)
    ref_now = now_utc or datetime.now(timezone.utc)
    try:
        event_dt = parse_utc_timestamp(payload["timestamp_utc"])
        delay_sec = (ref_now - event_dt).total_seconds()
        if delay_sec > max_delay_seconds:
            errors.append(f"Événement trop ancien ({int(delay_sec)}s > {max_delay_seconds}s)")
    except Exception as exc:
        errors.append(f"Erreur timestamp_utc: {exc}")

    return len(errors) == 0, errors


def build_validator(schema_path: Path = DEFAULT_SCHEMA_PATH) -> Draft202012Validator:
    schema = load_schema(schema_path)
    return Draft202012Validator(schema, format_checker=FormatChecker())