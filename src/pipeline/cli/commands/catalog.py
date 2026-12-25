"""Обработчики команд CLI."""
from __future__ import annotations
from pipeline.infrastructure.console import log
from pipeline.domain.report import current

DEFAULT_DATA = "data/kodik.json"


def fetch_command(args) -> None:
    from pipeline.infrastructure.providers.kodik.adapter import fetch_normalized
    from config.settings import kodik_token, kodik_translation_id
    from pipeline.infrastructure.storage.json_files import save_json

    records = fetch_normalized(
        token=args.token or kodik_token(),
        translation_id=args.translation_id or kodik_translation_id(),
        limit=args.limit,
        delay=args.delay,
        max_pages=args.max_pages,
    )
    if not records:
        # Не затираем прошлый дамп пустым результатом.
        raise SystemExit("Kodik API вернул 0 записей — файл не перезаписан. Проверьте токен и translation_id.")

    out = getattr(args, "out", None) or getattr(args, "data", DEFAULT_DATA)
    save_json(out, records)
    log.info("API -> %s: %s записей", out, len(records))
    if getattr(args, "command", "") == "sync":
        current().metric("получено из API", len(records))  # создано/обновлено считает load
    else:
        current().created = len(records)


def load_command(args) -> None:
    from pipeline.application.use_cases.import_content import main as load_main
    argv = [args.data]
    if args.genres:
        argv.append(args.genres)
    load_main(argv)


def sync_command(args) -> None:
    fetch_command(args)
    load_command(args)


def update_ongoing_command(args) -> None:
    from pipeline.application.use_cases.update_content import run
    run(args)


def fix_seasons_command(args) -> None:
    from pipeline.application.use_cases.fix_seasons import run
    run(args)
