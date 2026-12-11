"""Small PostgreSQL helpers (psycopg 3)."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator

import pandas as pd
import psycopg

from .config import settings


@contextmanager
def connect() -> Iterator[psycopg.Connection]:
    conn = psycopg.connect(settings.dsn, connect_timeout=10)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def read_sql(name: str) -> str:
    return (settings.sql_dir / name).read_text(encoding="utf-8")


def run_sql_file(conn: psycopg.Connection, name: str, params: dict | None = None) -> None:
    sql = read_sql(name)
    with conn.cursor() as cur:
        if params is None:
            cur.execute(sql)            # may contain several statements
        else:
            cur.execute(sql, params)


def copy_to_temp_table(conn: psycopg.Connection, table: str, df: pd.DataFrame) -> int:
    """Bulk-load a DataFrame into a TEXT-typed temporary table with COPY (fast,
    no row-by-row INSERTs).  Casting to the final types happens in SQL."""
    cols = list(df.columns)
    col_defs = ", ".join(f'"{c}" TEXT' for c in cols)
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {table}")
        cur.execute(f"CREATE TEMP TABLE {table} ({col_defs}) ON COMMIT DROP")
        col_list = ", ".join(f'"{c}"' for c in cols)
        values = df.astype(object).where(df.notna(), None).itertuples(index=False, name=None)
        with cur.copy(f"COPY {table} ({col_list}) FROM STDIN") as copy:
            for row in values:
                copy.write_row(tuple(None if v is None else str(v) for v in row))
    return len(df)
