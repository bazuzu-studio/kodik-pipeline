"""Единая точка входа. Источник данных — Kodik API /list.

Команды:
    python pipeline.py fetch            API -> data/kodik.json
    python pipeline.py load             data/kodik.json -> Postgres
    python pipeline.py sync             fetch + load (весь каталог)
    python pipeline.py update-ongoing   обновить серии/статус у онгоингов
    python pipeline.py fix-seasons      убрать дубли сезонов в БД (после fetch)
    python pipeline.py sync-voiceovers  справочник озвучек (voiceovers.json) -> Postgres
    python pipeline.py match-voiceovers найти id озвучек Kodik для voiceovers.json
    python pipeline.py sync-dubs        ссылки на плеер по каждой озвучке -> episode_sources (--by-title: онгоинги по тайтлам)
    python pipeline.py sync-schedule    даты серий и «следующая серия» из AniList
    python pipeline.py posters          постеры -> S3/MinIO
    python pipeline.py check-s3         проверка S3/MinIO
    python pipeline.py revalidate       сбросить кэш сайта вручную
    python pipeline.py check            сводка и проверка целостности БД (exit 1 при ошибках)

`sync` = fetch API -> load в Postgres. Постеры запускаются отдельно, чтобы
падение S3 не откатывало импорт каталога. `update-ongoing` не трогает
остальной каталог и рассчитан на частый запуск (например, раз в час).
"""

from __future__ import annotations

import argparse

from pipeline.cli import runner
from pipeline.cli.commands.check import add_check_parser
from pipeline.cli.commands.catalog import (
    fetch_command,
    load_command,
    sync_command,
    update_ongoing_command,
    fix_seasons_command,
)
from pipeline.cli.commands.voiceovers import (
    sync_voiceovers_command,
    match_voiceovers_command,
    sync_dubs_command,
)
from pipeline.cli.commands.media import (
    posters_command,
    check_s3_command,
)
from pipeline.cli.commands.maintenance import (
    sync_schedule_command,
    revalidate_command,
)

DEFAULT_DATA = "data/kodik.json"
DEFAULT_GENRES = None


def _add_api_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--limit", type=int, default=None, help="записей на страницу (по умолчанию KODIK_LIMIT)")
    p.add_argument("--delay", type=float, default=None, help="пауза между страницами, сек (KODIK_DELAY)")
    p.add_argument("--max-pages", type=int, help="ограничить число страниц (для проверок)")
    p.add_argument("--token", help="по умолчанию KODIK_TOKEN")
    p.add_argument("--translation-id", help="по умолчанию KODIK_TRANSLATION_ID")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pipeline.py",
        description="Импорт каталога Kodik API в Payload CMS",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("fetch", help="Kodik API /list -> JSON")
    p.add_argument("--out", default=DEFAULT_DATA)
    _add_api_args(p)
    p.set_defaults(func=fetch_command)

    p = sub.add_parser("load", help="JSON -> Postgres")
    p.add_argument("--data", default=DEFAULT_DATA)
    p.add_argument("--genres", default=DEFAULT_GENRES)
    p.set_defaults(func=load_command)

    p = sub.add_parser("sync", help="API -> JSON -> Postgres (весь каталог)")
    p.add_argument("--data", default=DEFAULT_DATA)
    p.add_argument("--genres", default=DEFAULT_GENRES)
    _add_api_args(p)
    p.set_defaults(func=sync_command)

    p = sub.add_parser(
        "update-ongoing",
        help="обновить серии и статус у сериалов со статусом ongoing («выходит»)",
    )
    _add_api_args(p)
    p.add_argument("--dry-run", action="store_true", help="выполнить всё, но откатить изменения в БД")
    p.add_argument("--no-recheck", action="store_true", help="не перепроверять тайтлы, пропавшие из онгоингов")
    p.add_argument("--recheck-limit", type=int, default=200, help="максимум перепроверяемых тайтлов за запуск")
    p.set_defaults(func=update_ongoing_command)

    p = sub.add_parser(
        "fix-seasons",
        help="объединить дубли сезонов и выровнять номера по data/kodik.json (без пересоздания контента)",
    )
    p.add_argument("--data", default=DEFAULT_DATA)
    p.add_argument("--dry-run", action="store_true", help="выполнить всё, но откатить изменения в БД")
    p.set_defaults(func=fix_seasons_command)

    p = sub.add_parser(
        "sync-voiceovers",
        help="справочник озвучек voiceovers.json -> таблица voiceovers (нужна коллекция Voiceovers в CMS)",
    )
    p.add_argument("--file", default="voiceovers.json")
    p.add_argument("--dry-run", action="store_true", help="выполнить всё, но откатить изменения в БД")
    p.set_defaults(func=sync_voiceovers_command)

    p = sub.add_parser(
        "match-voiceovers",
        help="найти id озвучек Kodik (translations/v2) для voiceovers.json; без --write ничего не меняет",
    )
    p.add_argument("--file", default="voiceovers.json")
    p.add_argument("--token", help="по умолчанию KODIK_TOKEN")
    p.add_argument("--types", default="anime-serial,anime", help="типы материалов Kodik")
    p.add_argument("--write", action="store_true", help="записать найденные id в voiceovers.json")
    p.add_argument(
        "--pick-largest",
        action="store_true",
        help="при нескольких озвучках с одним названием выбрать ту, у которой больше тайтлов",
    )
    p.add_argument(
        "--untracked", type=int, default=15, metavar="N",
        help="показать N самых крупных озвучек Kodik, которых нет в справочнике (0 — не показывать)",
    )
    p.set_defaults(func=match_voiceovers_command)

    p = sub.add_parser(
        "sync-dubs",
        help="ссылки на плеер по каждой озвучке справочника -> episode_sources (нужна коллекция EpisodeSources в CMS)",
    )
    p.add_argument("--only", nargs="+", metavar="SLUG|ID", help="только эти озвучки (slug или id Kodik)")
    p.add_argument("--ongoing-only", action="store_true", help="только онгоинги (быстро, для расписания)")
    p.add_argument(
        "--no-create-episodes", action="store_true",
        help="не создавать серии, которых нет в БД (по умолчанию серии других озвучек добавляются в список)",
    )
    p.add_argument(
        "--max-ahead", type=int, default=50, metavar="N",
        help="не создавать серию с номером дальше N от самой большой существующей (защита от чужой нумерации), по умолчанию 50",
    )
    p.add_argument(
        "--by-title", action="store_true",
        help="онгоинги из БД, один запрос Kodik на тайтл (в ответе сразу все озвучки) — быстрее --ongoing-only",
    )
    p.add_argument("--max-titles", type=int, help="для --by-title: не больше N тайтлов (для проверок)")
    p.add_argument(
        "--full", action="store_true",
        help="не пропускать озвучки, у которых по title_dubs ничего не изменилось (после fix-seasons, удаления серий)",
    )
    p.add_argument("--limit", type=int, default=None, help="записей на страницу (KODIK_LIMIT)")
    p.add_argument("--delay", type=float, default=None, help="пауза между страницами/запросами, сек (KODIK_DELAY)")
    p.add_argument("--max-pages", type=int, help="ограничить число страниц на озвучку (для проверок)")
    p.add_argument("--token", help="по умолчанию KODIK_TOKEN")
    p.add_argument("--dry-run", action="store_true", help="выполнить всё, но откатить изменения в БД")
    p.set_defaults(func=sync_dubs_command)

    p = sub.add_parser(
        "sync-schedule",
        help="расписание из AniList (по shikimori_id = idMal): episodes.airing_at и «следующая серия»",
    )
    p.add_argument("--state", default="data/schedule-state.json", help="файл состояния: какие тайтлы уже проверены")
    p.add_argument("--only-ongoing", action="store_true", help="только онгоинги (быстро, для крона)")
    p.add_argument("--all", action="store_true", help="перепроверить и уже проверенные тайтлы")
    p.add_argument("--overwrite", action="store_true", help="перезаписывать и уже вышедшие серии с датой")
    p.add_argument("--mal-id", type=int, help="только один тайтл (shikimori_id / idMal)")
    p.add_argument("--limit", type=int, help="не больше N тайтлов (для проверки)")
    p.add_argument("--delay", type=float, default=0.8, help="пауза между запросами к AniList, сек (лимит ~90/мин)")
    p.add_argument("--recheck-days", type=float, default=3.0, help="повторно проверять уже проверенный тайтл с новыми сериями без даты не чаще, чем раз в N дней")
    p.add_argument("--dry-run", action="store_true", help="выполнить всё, но откатить изменения в БД")
    p.set_defaults(func=sync_schedule_command)

    p = sub.add_parser("posters", help="постеры из API-данных -> S3/MinIO")
    p.add_argument("--data", default=DEFAULT_DATA)
    p.add_argument("--timeout", type=int, default=30)
    p.add_argument("--retries", type=int, default=4)
    p.add_argument("--max-bytes", type=int, default=10 * 1024 * 1024)
    p.add_argument("--refresh", action="store_true", help="перекачать уже заполненные постеры")
    p.add_argument("--workers", type=int, default=4, help="параллельных загрузок картинок")
    p.add_argument("--stage", choices=("all", "discover", "download", "register", "link", "retry", "audit"),
                   default="all", help="этап: поиск, передача, регистрация media, привязка, retry или аудит")
    p.set_defaults(func=posters_command)

    sub.add_parser("check-s3", help="проверить S3/MinIO").set_defaults(func=check_s3_command)
    sub.add_parser(
        "revalidate", help="сбросить кэш сайта (REVALIDATE_URL / REVALIDATE_SECRET)"
    ).set_defaults(func=revalidate_command)
    add_check_parser(sub)
    for command_parser in sub.choices.values():
        command_parser.add_argument("--report-json", metavar="PATH", help="записать итоги запуска в JSON")
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    runner.run(args)
