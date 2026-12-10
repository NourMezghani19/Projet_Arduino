"""Intégration : nécessite ECOSTREAM_DSN et une base contenant measurements."""
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "airflow/dags"))
DSN = os.getenv("ECOSTREAM_DSN")


@pytest.mark.skipif(not DSN, reason="ECOSTREAM_DSN non défini")
def test_relance_sans_doublon():
    import psycopg2
    import ecostream_tasks as t

    def count():
        with psycopg2.connect(DSN) as c, c.cursor() as cur:
            cur.execute("SELECT count(*) FROM daily_station_agg WHERE ds = '2026-12-10'")
            return cur.fetchone()[0]

    t.aggregate("2026-12-10")
    first = count()
    t.aggregate("2026-12-10")
    assert count() == first
