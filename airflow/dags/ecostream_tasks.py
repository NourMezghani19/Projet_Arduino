"""Les 4 traitements du DAG. Chacun est idempotent sur ds (la date traitée)."""
import os
import sys
from pathlib import Path

import psycopg2

PROJECT = Path(os.getenv("ECOSTREAM_PROJECT", "/opt/airflow/project"))

DDL = """
CREATE TABLE IF NOT EXISTS daily_quality (
  ds date, station_id text, n_total int, n_missing int, n_duplicates int,
  n_out_of_range int, PRIMARY KEY (ds, station_id));
CREATE TABLE IF NOT EXISTS daily_station_agg (
  ds date, station_id text, n int, mean_temp_c float, min_temp_c float,
  max_temp_c float, mean_humidity_pct float, mean_pm25_ugm3 float,
  PRIMARY KEY (ds, station_id));
CREATE TABLE IF NOT EXISTS daily_model_eval (
  ds date, methode text, type text, "precision" float, rappel float, f1 float,
  fausses_alertes_h float, PRIMARY KEY (ds, methode, type));
"""

DAY = ("timestamp_utc >= %(ds)s::date::timestamp AT TIME ZONE 'UTC' AND "
       "timestamp_utc < (%(ds)s::date + 1)::timestamp AT TIME ZONE 'UTC'")


def execute(statements, params=None):
    """Une seule transaction : tout passe, ou rien."""
    connection = psycopg2.connect(os.environ["ECOSTREAM_DSN"])
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute("SET TIME ZONE 'UTC'")
            for statement in statements:
                cursor.execute(statement, params)
    finally:
        connection.close()


def quality(ds):
    execute([DDL, "DELETE FROM daily_quality WHERE ds = %(ds)s", f"""
        INSERT INTO daily_quality
        SELECT %(ds)s, station_id, count(*),
          count(*) FILTER (WHERE temperature_c IS NULL OR humidity_pct IS NULL
                           OR pressure_hpa IS NULL),
          count(*) - count(DISTINCT timestamp_utc),
          count(*) FILTER (WHERE temperature_c NOT BETWEEN -40 AND 85
                           OR humidity_pct NOT BETWEEN 0 AND 100
                           OR pressure_hpa NOT BETWEEN 300 AND 1100
                           OR pm25_ugm3 < 0)
        FROM measurements WHERE {DAY} GROUP BY station_id"""], {"ds": ds})


def aggregate(ds):
    if (PROJECT / "FAIL_AGGREGATION").exists():  # test d'échec volontaire
        raise RuntimeError("Échec volontaire : supprimer FAIL_AGGREGATION")
    execute([DDL, "DELETE FROM daily_station_agg WHERE ds = %(ds)s", f"""
        INSERT INTO daily_station_agg
        SELECT %(ds)s, station_id, count(*), avg(temperature_c), min(temperature_c),
          max(temperature_c), avg(humidity_pct), avg(pm25_ugm3)
        FROM measurements WHERE {DAY} GROUP BY station_id"""], {"ds": ds})


def evaluate(ds):
    sys.path.insert(0, str(PROJECT / "ml"))
    import pandas as pd
    import detect_baseline
    import detect_iforest

    table = pd.concat([detect_baseline.run(), detect_iforest.run()])
    connection = psycopg2.connect(os.environ["ECOSTREAM_DSN"])
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute(DDL)
            cursor.execute("DELETE FROM daily_model_eval WHERE ds = %s", (ds,))
            cursor.executemany(
                "INSERT INTO daily_model_eval VALUES (%s,%s,%s,%s,%s,%s,%s)",
                [(ds, r.methode, r.type, float(r.precision), float(r.rappel),
                  float(r.f1), float(r.fausses_alertes_h))
                 for r in table.itertuples()])
    finally:
        connection.close()


def report(ds):
    connection = psycopg2.connect(os.environ["ECOSTREAM_DSN"])
    lines = [f"# Rapport EcoStream du {ds}", ""]
    try:
        with connection, connection.cursor() as cursor:
            for title, name, order in [
                    ("Qualité", "daily_quality", "station_id"),
                    ("Agrégats par station", "daily_station_agg", "station_id"),
                    ("Évaluation (jeu synthétique)", "daily_model_eval",
                     "methode, type")]:
                cursor.execute(f"SELECT * FROM {name} WHERE ds = %s ORDER BY {order}", (ds,))
                head = [c[0] for c in cursor.description]
                lines += [f"## {title}", "", "| " + " | ".join(head) + " |",
                          "|" + "---|" * len(head)]
                lines += ["| " + " | ".join(
                    f"{v:.3f}" if isinstance(v, float) else str(v) for v in row) + " |"
                    for row in cursor.fetchall()]
                lines.append("")
    finally:
        connection.close()
    out = PROJECT / "docs/reports"
    out.mkdir(parents=True, exist_ok=True)
    (out / f"report_{ds}.md").write_text("\n".join(lines), encoding="utf-8")
