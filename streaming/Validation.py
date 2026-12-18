import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Tuple

from jsonschema import Draft202012Validator, FormatChecker

logger = logging.getLogger("ecostream.validation")

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_SCHEMA_PATH = BASE_DIR / "schemas" / "measurement_v1.json"
MAX_DELAY_SECONDS = int(os.getenv("MAX_EVENT_DELAY_SECONDS", "300"))

PLAUSIBLE_RANGES = {
    "temperature_c": (-40.0, 85.0),
    "humidity_pct": (0.0, 100.0),
    "pressure_hpa": (300.0, 1200.0),
    "pm25_ugm3": (0.0, 1000.0),
}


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


def build_validator(schema_path: Path = DEFAULT_SCHEMA_PATH) -> Draft202012Validator:
    schema = load_schema(schema_path)
    return Draft202012Validator(schema, format_checker=FormatChecker())


class StreamValidator:
    """Validateur : schéma JSON, valeurs manquantes, plages, retard, doublons et ordre temporel."""

    def __init__(
        self,
        schema_validator: Draft202012Validator | None = None,
        max_delay_seconds: int = MAX_DELAY_SECONDS,
        max_seen_ids: int = 20000,
    ):
        self.schema_validator = schema_validator or build_validator()
        self.max_delay_seconds = max_delay_seconds
        self.max_seen_ids = max_seen_ids
        self.seen_event_ids: set[str] = set()
        # Dernier horodatage accepté par station (contrôle de l'ordre temporel)
        self.last_ts_by_station: dict[str, datetime] = {}
        self.rejection_counts: dict[str, int] = {
            "schema": 0,
            "plage": 0,
            "doublon": 0,
            "retard": 0,
            "ordre": 0,
        }

    def _reject(self, reason: str, details: list[str], event_id: Any = None) -> Tuple[bool, str, list[str]]:
        self.rejection_counts[reason] = self.rejection_counts.get(reason, 0) + 1
        logger.warning(
            "Rejet [%s] event_id=%s | details=%s | totaux=%s",
            reason,
            event_id,
            details,
            self.rejection_counts,
        )
        return False, reason, details

    def validate_event(
        self,
        payload: Any,
        now_utc: datetime | None = None,
    ) -> Tuple[bool, str | None, list[str]]:
        """Retourne (est_valide, motif_rejet, liste_erreurs)."""
        if not isinstance(payload, dict):
            return self._reject("schema", ["Le message doit être un objet JSON"])

        event_id = payload.get("event_id")

        # 1. Validation du schéma JSON
        schema_errors = sorted(self.schema_validator.iter_errors(payload), key=lambda e: list(e.path))
        if schema_errors:
            msgs = [
                f"Schéma ({'.'.join(str(p) for p in err.path) or '<racine>'}): {err.message}"
                for err in schema_errors
            ]
            # Si l'erreur JSON Schema vient de minimum/maximum, on la classe en 'plage'
            is_range_err = any(err.validator in ("minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum") for err in schema_errors)
            return self._reject("plage" if is_range_err else "schema", msgs, event_id)

        # 2. Cohérence quality_flag et valeurs null (données manquantes autorisées si quality_flag='missing')
        q_flag = payload.get("quality_flag")
        temp = payload.get("temperature_c")
        if q_flag == "missing" and temp is not None:
            return self._reject("schema", ["quality_flag='missing' mais temperature_c n'est pas null"], event_id)
        if q_flag == "ok" and temp is None:
            return self._reject("schema", ["quality_flag='ok' mais temperature_c est null"], event_id)

        # 3. Vérification des plages plausibles (ignore les champs None si quality_flag == 'missing')
        range_errors: list[str] = []
        for field, (min_val, max_val) in PLAUSIBLE_RANGES.items():
            val = payload.get(field)
            if val is None:
                continue
            if not (min_val <= float(val) <= max_val):
                range_errors.append(f"{field}={val} hors plage [{min_val}, {max_val}]")
        if range_errors:
            return self._reject("plage", range_errors, event_id)

        # 4. Vérification du retard maximal
        ref_now = now_utc or datetime.now(timezone.utc)
        try:
            event_dt = parse_utc_timestamp(payload["timestamp_utc"])
            delay_sec = (ref_now - event_dt).total_seconds()
            if delay_sec > self.max_delay_seconds:
                return self._reject(
                    "retard",
                    [f"Événement trop ancien ({int(delay_sec)}s > {self.max_delay_seconds}s)"],
                    event_id,
                )
        except Exception as exc:
            return self._reject("schema", [f"Erreur timestamp_utc: {exc}"], event_id)

        # 5. Déduplication des event_id (doublons MQTT QoS 1)
        if event_id in self.seen_event_ids:
            return self._reject("doublon", [f"Doublon détecté pour event_id={event_id}"], event_id)

        # 6. Ordre temporel : par station, un événement plus ancien que le dernier
        #    événement accepté est rejeté (horloge déréglée ou message rejoué en retard)
        station_id = payload["station_id"]
        last_dt = self.last_ts_by_station.get(station_id)
        if last_dt is not None and event_dt < last_dt:
            return self._reject(
                "ordre",
                [f"Événement antérieur au dernier accepté pour {station_id} "
                 f"({event_dt.isoformat()} < {last_dt.isoformat()})"],
                event_id,
            )

        if len(self.seen_event_ids) >= self.max_seen_ids:
            self.seen_event_ids.clear()
        self.seen_event_ids.add(event_id)
        self.last_ts_by_station[station_id] = event_dt

        return True, None, []


# Fonction conservée pour compatibilité avec les tests du Bloc 1
def validate_measurement(
    payload: Any,
    validator: Draft202012Validator,
    now_utc: datetime | None = None,
    max_delay_seconds: int = MAX_DELAY_SECONDS,
) -> Tuple[bool, list[str]]:
    sv = StreamValidator(schema_validator=validator, max_delay_seconds=max_delay_seconds)
    ok, _, errors = sv.validate_event(payload, now_utc=now_utc)
    return ok, errors