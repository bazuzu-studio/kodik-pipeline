"""CLI команды check."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from rich import box
from rich.table import Table
from rich.text import Text

from pipeline.application.use_cases import check as checks
from pipeline.domain.report import current
from pipeline.infrastructure import console

ROOT = Path(__file__).resolve().parents[4]
STYLE = {"OK": "bold green", "WARNINGS": "bold yellow", "ERRORS": "bold red", "ERROR": "red", "WARNING": "yellow"}


def add_check_parser(sub) -> None:
    p = sub.add_parser("check", help="сводка и проверка целостности БД; exit 1 при ошибках")
    p.add_argument("--json", action="store_true", help="JSON в stdout вместо таблиц")
    p.add_argument("--section", nargs="+", action="extend", choices=(*checks.SECTIONS, *checks.ALIASES),
                   help="только эти секции (по умолчанию все)")
    p.add_argument("--days", type=int, default=7, help="окно для «добавлено за N дней» (по умолчанию 7)")
    p.add_argument("--s3", action="store_true", help="сверить media с бакетом S3 (читает весь список объектов)")
    p.add_argument("--state", default="data/schedule-state.json", help="файл состояния sync-schedule")
    p.add_argument("--genres", default=str(ROOT / "genres.json"))
    p.add_argument("--voiceovers", default=str(ROOT / "voiceovers.json"))
    p.set_defaults(func=check_command)


def _reference(path: str, key) -> list[str] | None:
    """Значения из справочника; None — файла нет или он повреждён."""
    try:
        return [key(item) for item in json.loads(Path(path).read_text(encoding="utf-8"))]
    except (OSError, ValueError, KeyError, TypeError):
        return None


def check_command(args: argparse.Namespace) -> None:
    from config.settings import database_url
    from pipeline.infrastructure.database.connection import readonly
    from pipeline.infrastructure.database.repositories.check import Db

    if args.days < 1:
        raise SystemExit("--days должен быть >= 1")
    s3 = None
    wants_media = not args.section or {"media", "s3", "health"} & set(args.section)
    if (args.s3 or "s3" in (args.section or [])) and wants_media:
        from config.settings import S3Config
        from pipeline.infrastructure.storage import media_storage
        cfg = S3Config.from_env()
        s3 = (media_storage.build_client(cfg), cfg)

    from pipeline.domain.text import slugify
    with readonly(database_url()) as conn:
        result = checks.run_checks(
            Db(conn), args.section, days=args.days, state_path=args.state, s3=s3,
            genres=_reference(args.genres, lambda g: g["title"].casefold()),
            voiceover_slugs=_reference(args.voiceovers, lambda v: v.get("slug") or slugify(v["title"])),
        )

    data = checks.to_dict(result, days=args.days)
    errors, warnings = result.totals()
    report = current()
    report.metric("вердикт", result.verdict)
    report.metric("error", errors)
    report.metric("warning", warnings)
    for problem in result.problems:
        if problem.severity == checks.ERROR:
            report.errors.append((problem.code, problem.section, f"{problem.message}: {problem.count}"))
    if args.json:
        print(json.dumps(data, ensure_ascii=False, indent=2))
    else:
        render(result)
    if errors:
        raise SystemExit(1)


def _table(title: str, columns: list[str]) -> Table:
    table = Table(title=Text(title), box=box.SIMPLE_HEAVY, title_justify="left")
    for column in columns:
        table.add_column(column, overflow="fold")
    return table


def _cells(row) -> list[Text]:
    return [Text("—" if v is None else str(v)) for v in row]


def render(result: checks.Result) -> None:
    out = console.console()
    for name, section in result.sections.items():
        out.rule(Text(name), align="left")
        if section.metrics:
            table = _table(f"{name}: показатели", ["показатель", "значение"])
            for _, label, value in section.metrics:
                table.add_row(*_cells([label, value]))
            out.print(table)
        for spec in section.tables:
            if not spec["rows"]:
                out.print(Text(f"{spec['title']}: пусто"))
                continue
            table = _table(spec["title"], spec["columns"])
            for row in spec["rows"]:
                table.add_row(*_cells(row))
            out.print(table)
        for note in section.notes:
            out.print(Text(f"примечание: {note}", style="dim"))
    problems = result.sorted_problems()
    if problems:
        table = _table("Проблемы по приоритету", ["уровень", "секция", "проблема", "кол-во"])
        for p in problems:
            table.add_row(Text(p.severity, style=STYLE[p.severity]), *_cells([p.section, p.message, p.count]))
        out.print(table)
    errors, warnings = result.totals()
    out.print(Text(f"ИТОГ: {result.verdict} (errors: {errors}, warnings: {warnings})", style=STYLE[result.verdict]))
