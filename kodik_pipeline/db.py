"""Общие помощники для работы с Postgres."""

from __future__ import annotations

import os
import time
from contextlib import contextmanager
from typing import Iterator

import psycopg2
from psycopg2.extensions import connection as PgConnection


@contextmanager
def transaction(database_url: str, *, dry_run: bool = False) -> Iterator[PgConnection]:
    """Открывает соединение, коммитит при успехе, откатывает при ошибке.

    dry_run=True — всё выполняется, но в конце откатывается (для --dry-run).
    """
    conn = psycopg2.connect(database_url)
    conn.autocommit = False
    try:
        yield conn
        if dry_run:
            conn.rollback()
        else:
            conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def table_columns(cur, table_name: str) -> set[str]:
    """Колонки таблицы — чтобы INSERT/UPDATE собирались только из реально
    существующих полей (schema-tolerant)."""
    cur.execute(
        """
        SELECT column_name FROM information_schema.columns
        WHERE table_name = %(t)s AND table_schema = 'public'
        """,
        {"t": table_name},
    )
    return {row[0] for row in cur.fetchall()}


def try_advisory_lock(cur, name: str = "kodik-pipeline-write", *, wait: float | None = None) -> bool:
    """Транзакционный advisory-lock: не даёт двум записывающим задачам
    (sync/load и update-ongoing) работать одновременно. Снимается сам при
    commit/rollback.

    Если блокировка занята, ждём до wait секунд (по умолчанию
    PIPELINE_LOCK_WAIT, 300), чтобы запуски по расписанию не пропадали.
    False — так и не освободилась."""
    if wait is None:
        try:
            wait = float(os.environ.get("PIPELINE_LOCK_WAIT", "").strip() or 300)
        except ValueError:
            wait = 300.0
    deadline = time.monotonic() + wait
    announced = False
    while True:
        cur.execute("SELECT pg_try_advisory_xact_lock(hashtext(%s))", (name,))
        if cur.fetchone()[0]:
            return True
        if time.monotonic() >= deadline:
            return False
        if not announced:
            print(f"Другая задача пишет в БД — жду до {wait:g} с...")
            announced = True
        time.sleep(5)
