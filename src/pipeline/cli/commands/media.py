"""CLI handlers for media assets with live progress output."""
from __future__ import annotations

from pipeline.domain.report import current
from pipeline.infrastructure.console import log, progress


def _run_stage(name: str, func):
    log.info("Этап: %s", name)
    return func()


def posters_command(args) -> None:
    from config.settings import S3Config, database_url
    from pipeline.application.use_cases.media_assets import discover, transfer_pending, register_uploaded, link_registered, audit
    from pipeline.infrastructure.database.connection import transaction
    from pipeline.infrastructure.storage import media_storage
    from pipeline.infrastructure.storage.json_files import load_json

    report = current()
    log.info("Модуль постеров: этап %s, workers %s", args.stage, args.workers)

    if args.stage in {'discover', 'all'}:
        def do_discover():
            records = list(load_json(args.data))
            log.info("Источник: %s, записей в JSON: %s", args.data, len(records))
            with transaction(database_url()) as conn:
                with conn.cursor() as cur:
                    count = discover(cur, records, refresh=args.refresh)
            report.metric("заданий обнаружено/обновлено", count)
        _run_stage("1/4 DISCOVER — поиск изображений", do_discover)

    if args.stage in {'download', 'all', 'retry'}:
        def do_download():
            cfg = S3Config.from_env()
            log.info("S3: проверка бакета %s", cfg.bucket)
            s3 = media_storage.build_client(cfg, max_connections=max(args.workers, 10))
            s3.head_bucket(Bucket=cfg.bucket)
            with progress("posters: загрузка") as bar:
                def on_progress(done, total, ok, failed, elapsed, detail):
                    bar.set_total(total)
                    if done > bar.done:
                        bar.advance(done - bar.done)
                    if ": ERROR:" in detail:
                        log.error("%s", detail)

                ok, failed = transfer_pending(
                    s3=s3, cfg=cfg, workers=args.workers, timeout=args.timeout,
                    retries=args.retries, max_bytes=args.max_bytes,
                    retry_failed=(args.stage == 'retry'), progress=on_progress,
                )
            report.metric("загружено в S3", ok)
        _run_stage("2/4 DOWNLOAD — скачивание и S3", do_download)

    if args.stage in {'register', 'all'}:
        def do_register():
            created, existing = register_uploaded()
            report.created += created
            report.skipped += existing
            report.metric("media уже существовали", existing)
        _run_stage("3/4 REGISTER — регистрация media", do_register)

    if args.stage in {'link', 'all'}:
        def do_link():
            linked = link_registered()
            report.updated += linked
            report.metric("привязано media к content", linked)
        _run_stage("4/4 LINK — привязка к контенту", do_link)

    if args.stage == 'audit':
        rows = audit()
        for status, kind, count in rows:
            report.metric(f"{kind}: {status}", count)


def check_s3_command(args) -> None:
    from config.settings import S3Config
    from pipeline.infrastructure.storage.media_storage import check_connection
    check_connection(S3Config.from_env())
