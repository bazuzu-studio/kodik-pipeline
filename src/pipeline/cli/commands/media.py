"""CLI handlers for media assets with live progress output."""
from __future__ import annotations

import sys
import time


def _duration(seconds: float) -> str:
    seconds = max(0, int(seconds))
    if seconds < 60:
        return f"{seconds}с"
    return f"{seconds // 60}м {seconds % 60:02d}с"


def _progress(done: int, total: int, ok: int, failed: int, elapsed: float, detail: str) -> None:
    if total == 0:
        print("  Нет заданий для скачивания.")
        return
    percent = done * 100 / total
    rate = done / elapsed if elapsed > 0 else 0
    eta = (total - done) / rate if rate > 0 else 0
    width = 24
    filled = int(width * done / total)
    bar = "#" * filled + "-" * (width - filled)
    # Перерисовываем одну строку; ошибки выводим отдельной строкой, чтобы не потерять их.
    line = (f"  [{bar}] {done}/{total} ({percent:5.1f}%) "
            f"OK: {ok} | ERR: {failed} | {rate:.1f}/с | прошло {_duration(elapsed)} | осталось ~{_duration(eta)}")
    print("\r" + line[:180].ljust(180), end="", flush=True)
    if detail.startswith("ERROR:") or ": ERROR:" in detail:
        print("\n  " + detail, flush=True)
    if done == total:
        print("", flush=True)


def _run_stage(name: str, func):
    started = time.monotonic()
    print(f"\n=== {name} ===", flush=True)
    result = func()
    print(f"--- {name}: завершено за {_duration(time.monotonic() - started)} ---", flush=True)
    return result


def posters_command(args) -> None:
    from config.settings import S3Config, database_url
    from pipeline.application.use_cases.media_assets import discover, transfer_pending, register_uploaded, link_registered, audit
    from pipeline.infrastructure.database.connection import transaction
    from pipeline.infrastructure.storage import media_storage
    from pipeline.infrastructure.storage.json_files import load_json

    overall_started = time.monotonic()
    print(f"Модуль постеров | этап: {args.stage} | workers: {args.workers}", flush=True)

    if args.stage in {'discover', 'all'}:
        def do_discover():
            records = list(load_json(args.data))
            print(f"Источник: {args.data} | записей в JSON: {len(records)}", flush=True)
            with transaction(database_url()) as conn:
                with conn.cursor() as cur:
                    count = discover(cur, records, refresh=args.refresh)
            print(f"Заданий обнаружено/обновлено: {count}", flush=True)
        _run_stage("1/4 DISCOVER — поиск изображений", do_discover)

    if args.stage in {'download', 'all', 'retry'}:
        def do_download():
            cfg = S3Config.from_env()
            print(f"S3: проверка бакета {cfg.bucket}...", flush=True)
            s3 = media_storage.build_client(cfg, max_connections=max(args.workers, 10))
            s3.head_bucket(Bucket=cfg.bucket)
            print("S3 доступен. Получаю очередь и начинаю загрузку...", flush=True)
            ok, failed = transfer_pending(
                s3=s3, cfg=cfg, workers=args.workers, timeout=args.timeout,
                retries=args.retries, max_bytes=args.max_bytes,
                retry_failed=(args.stage == 'retry'), progress=_progress,
            )
            print(f"Итог скачивания: успешно={ok}, ошибок={failed}", flush=True)
        _run_stage("2/4 DOWNLOAD — скачивание и S3", do_download)

    if args.stage in {'register', 'all'}:
        def do_register():
            created, existing = register_uploaded()
            print(f"Media: создано={created}, найдено существующих={existing}", flush=True)
        _run_stage("3/4 REGISTER — регистрация media", do_register)

    if args.stage in {'link', 'all'}:
        def do_link():
            linked = link_registered()
            print(f"Привязано media к content: {linked}", flush=True)
        _run_stage("4/4 LINK — привязка к контенту", do_link)

    if args.stage == 'audit':
        rows = audit()
        print("Реестр изображений:")
        for status, kind, count in rows:
            print(f"  {kind:8} {status:10} {count}")

    print(f"\nВесь запуск завершён за {_duration(time.monotonic() - overall_started)}.", flush=True)


def check_s3_command(args) -> None:
    from config.settings import S3Config
    from pipeline.infrastructure.storage.media_storage import check_connection
    check_connection(S3Config.from_env())
