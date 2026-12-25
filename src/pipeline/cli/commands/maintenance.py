"""Обработчики команд CLI."""
from __future__ import annotations


def sync_schedule_command(args) -> None:
    from pipeline.application.use_cases.sync_schedule import run
    run(args)


def revalidate_command(args) -> None:
    from pipeline.infrastructure.http.revalidate import notify_frontend
    from pipeline.domain.report import current
    if not notify_frontend():
        raise SystemExit(1)
    current().updated = 1
