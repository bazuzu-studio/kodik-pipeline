"""Обёртка команды: логи, итоговая таблица, --report-json. Коды возврата не меняет."""
from __future__ import annotations

import sys
import time

from rich import box
from rich.table import Table
from rich.text import Text

from pipeline.domain import report as reports
from pipeline.infrastructure import console
from pipeline.infrastructure.storage.json_files import save_json

# Для этих команд таблица итогов не нужна: check сам печатает вердикт.
NO_SUMMARY = {"check"}
STATUS_STYLE = {"ok": "green", "errors": "yellow", "failed": "red", "locked": "yellow"}


def duration_text(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.1f} с"
    minutes, sec = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours} ч {minutes:02d} м {sec:02d} с" if hours else f"{minutes} м {sec:02d} с"


def _table(title: str, columns: list[str], rows: list[list]) -> Table:
    table = Table(title=Text(title), box=box.SIMPLE_HEAVY, title_justify="left")
    for column in columns:
        table.add_column(column, overflow="fold")
    for row in rows:
        table.add_row(*(Text(str(v)) for v in row))  # Text: «[..]» в названиях — не разметка
    return table


def render(report: reports.RunReport) -> None:
    out = console.console()
    dry = " [DRY-RUN, изменения откатены]" if report.dry_run else ""
    out.print()
    out.print(_table(f"Итог {report.command}: {report.status.upper()}{dry}",
                     ["создано", "обновлено", "пропущено", "ошибки", "длительность"],
                     [[report.created, report.updated, report.skipped, len(report.errors),
                       duration_text(report.duration)]]), style=STATUS_STYLE[report.status])
    if report.metrics:
        out.print(_table("Подробности", ["показатель", "значение"], [list(kv) for kv in report.metrics.items()]))
    if report.skips:
        out.print(_table("Самые крупные пропуски", ["тайтл", "причина", "вес"],
                         [[s["title"], s["reason"], s["weight"]] for s in report.top_skips()]))
    if report.errors:
        out.print(_table("Ошибки по типам", ["тип", "кол-во", "пример"],
                         [[g["type"], g["count"], g["sample"][:200]] for g in report.error_groups()]))


def run(args) -> None:
    command = args.command
    console.setup(stderr=bool(getattr(args, "json", False)))
    report = reports.start(command, dry_run=bool(getattr(args, "dry_run", False)))
    started = time.monotonic()
    failure: BaseException | None = None
    try:
        args.func(args)
    except SystemExit as exc:
        failure = exc
        code = exc.code
        report.exit_code = code if isinstance(code, int) else (0 if code is None else 1)
        report.message = code if isinstance(code, str) else ""
    except BaseException as exc:
        failure = exc
        report.exit_code = 130 if isinstance(exc, KeyboardInterrupt) else 1
        report.message = f"{type(exc).__name__}: {exc}"
        report.error(exc, command)
    report.duration = time.monotonic() - started
    if report.locked and not report.errors:
        report.status = "locked"
    elif report.exit_code and command != "check":
        report.status = "failed"
        if not report.errors:
            report.error(report.message or f"код возврата {report.exit_code}", command)
    elif report.errors:
        report.status = "errors"
    try:
        if command not in NO_SUMMARY:
            render(report)
        if getattr(args, "report_json", None):
            save_json(args.report_json, report.to_dict())
    except OSError as exc:  # отчёт не должен менять код возврата команды
        print(f"Не удалось записать отчёт: {exc}", file=sys.stderr)
    if failure is not None:
        raise failure
