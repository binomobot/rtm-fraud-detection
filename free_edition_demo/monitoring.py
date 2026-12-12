"""Create the SQL monitoring views defined in ``monitoring.sql``."""

from __future__ import annotations

import os

from .common import CATALOG, GOLD_TABLE, SCHEMA


def _sql_script() -> str:
    path = os.path.join(os.path.dirname(__file__), "monitoring.sql")
    with open(path, encoding="utf-8") as handle:
        return handle.read()


def create_views(spark) -> None:
    """Execute every statement of ``monitoring.sql`` on the current warehouse."""
    script = _sql_script().format(
        catalog=CATALOG,
        schema=SCHEMA,
        gold=GOLD_TABLE,
    )
    for statement in script.split(";"):
        sql = statement.strip()
        if sql:
            spark.sql(sql)
