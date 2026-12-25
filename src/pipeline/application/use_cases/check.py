"""Команда check: сводка по БД (и опционально бакету S3) и проверка целостности.

Ничего не пишет: соединение read-only, autocommit, без долгих транзакций.
Kodik и AniList не запрашиваются. Отсутствующие колонки/таблицы не роняют
команду — метрика пропускается с примечанием.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any
from urllib.parse import unquote

from pipeline.domain.release_status import ONGOING
from pipeline.infrastructure.database.repositories.check import Db, blank, dangling
from pipeline.infrastructure.database.repositories.release_status import status_column

SECTIONS = ("content", "seasons", "episodes", "voiceovers", "users", "media", "schedule", "health")
ALIASES = {"dubs": "voiceovers", "s3": "media"}
ERROR, WARNING = "ERROR", "WARNING"
ASSET_RE = "asset-[0-9a-f]{64}"


@dataclass
class Section:
    name: str
    metrics: list[tuple[str, str, Any]] = field(default_factory=list)  # (ключ, подпись, значение)
    tables: list[dict[str, Any]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def metric(self, key: str, label: str, value: Any) -> Any:
        self.metrics.append((key, label, _plain(value)))
        return value

    def table(self, key: str, title: str, columns: list[str], rows: list) -> None:
        self.tables.append({"key": key, "title": title, "columns": columns,
                            "rows": [[_plain(v) for v in row] for row in rows]})

    def note(self, text: str) -> None:
        self.notes.append(text)


@dataclass
class Problem:
    severity: str
    section: str
    code: str
    message: str
    count: int


@dataclass
class Result:
    sections: dict[str, Section] = field(default_factory=dict)
    problems: list[Problem] = field(default_factory=list)

    def problem(self, severity: str, section: str, code: str, message: str, count: int = 1) -> None:
        if count:
            self.problems.append(Problem(severity, section, code, message, int(count)))

    def totals(self) -> tuple[int, int]:
        errors = sum(p.severity == ERROR for p in self.problems)
        return errors, len(self.problems) - errors

    @property
    def verdict(self) -> str:
        errors, warnings = self.totals()
        return "ERRORS" if errors else "WARNINGS" if warnings else "OK"

    def sorted_problems(self) -> list[Problem]:
        return sorted(self.problems, key=lambda p: (p.severity != ERROR, -p.count, p.code))


def _plain(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M") if value.tzinfo else value.strftime("%Y-%m-%d %H:%M")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value


def mask_login(value: str | None) -> str:
    """ivan.petrov@gmail.com -> i***@g***.com"""
    if not value:
        return "—"
    name, at, domain = value.partition("@")
    if not at:
        return f"{name[:1]}***"
    host, dot, zone = domain.rpartition(".")
    return f"{name[:1]}***@{host[:1]}***{dot}{zone}" if dot else f"{name[:1]}***@{domain[:1]}***"


def _title_expr(db: Db, alias: str = "c") -> str:
    parts = [f"NULLIF({alias}.{c}, '')" for c in ("title_ru", "title_en", "slug") if db.has("content", c)]
    return f"COALESCE({', '.join(parts + [f'{alias}.id::text'])})"


def _missing(section: Section, what: str) -> None:
    section.note(f"пропущено: нет {what} (миграция CMS не применена?)")


# ─── content ─────────────────────────────────────────────────────

def content(db: Db, s: Section, r: Result, ctx: dict) -> None:
    if not db.has("content", "id"):
        r.problem(ERROR, s.name, "no_content_table", "нет таблицы content")
        return
    title = _title_expr(db)
    s.metric("total", "всего тайтлов", db.count("content"))
    if db.has("content", "type"):
        by_type = db.rows("SELECT COALESCE(type::text, '—'), count(*) FROM content GROUP BY 1 ORDER BY 2 DESC")
        s.table("by_type", "По типу", ["type", "count"], by_type)
        r.problem(ERROR, s.name, "empty_type", "тайтлы без type", db.count("content", blank("type")))
    column = status_column()
    if db.has("content", column):
        s.table("by_release_status", "По статусу выхода", ["status", "count"],
                db.rows(f"SELECT COALESCE({column}::text, '—'), count(*) FROM content GROUP BY 1 ORDER BY 2 DESC"))
    else:
        _missing(s, f"content.{column}")
    for name in ("kodik_id", "shikimori_id"):
        if db.has("content", name):
            empty = db.count("content", blank(name))
            s.metric(f"with_{name}", f"с {name}", db.count("content") - empty)
            s.metric(f"without_{name}", f"без {name}", empty)
    for name in ("title_en", "slug"):
        if db.has("content", name):
            r.problem(ERROR, s.name, f"empty_{name}", f"тайтлы с пустым {name}", db.count("content", blank(name)))
    for name, label in (("poster_id", "без постера"), ("backdrop_id", "без backdrop")):
        if db.has("content", name):
            n = s.metric(f"without_{name}", label, db.count("content", f"{name} IS NULL"))
            r.problem(WARNING, s.name, f"no_{name}", f"тайтлы {label}", n)
            if db.has("media", "id"):
                r.problem(ERROR, s.name, f"broken_{name}", f"content.{name} указывает на несуществующую media",
                          db.count("content c", dangling("content", name, "media")))
        else:
            _missing(s, f"content.{name}")
    for name, label in (("meta_title", "пустой meta.title"), ("meta_description", "пустой meta.description")):
        if db.has("content", name):
            n = s.metric(f"empty_{name}", label, db.count("content", blank(name)))
            r.problem(WARNING, s.name, f"empty_{name}", label, n)
        else:
            _missing(s, f"content.{name}")

    if db.has("content_rels", "parent_id", "genres_id") and db.has("genres", "id", "title"):
        linked = "EXISTS (SELECT 1 FROM content_rels x WHERE x.parent_id = c.id AND x.genres_id IS NOT NULL)"
        n = s.metric("without_genres", "без жанров", db.count("content c", f"NOT {linked}"))
        r.problem(WARNING, s.name, "no_genres", "тайтлы без жанров", n)
        known = ctx.get("genres")
        if known:
            rows = db.rows(
                "SELECT g.title, count(DISTINCT x.parent_id) FROM genres g JOIN content_rels x ON x.genres_id = g.id "
                "WHERE lower(g.title) <> ALL(%s) GROUP BY g.title ORDER BY 2 DESC", (known,))
            n = s.metric("with_unmapped_genres", "с жанрами вне genres.json", db.one(
                "SELECT count(DISTINCT x.parent_id) FROM content_rels x JOIN genres g ON g.id = x.genres_id "
                "WHERE lower(g.title) <> ALL(%s)", (known,)))
            s.table("unmapped_genres", "Жанры вне genres.json (топ-10)", ["жанр", "тайтлов"], rows[:10])
            r.problem(WARNING, s.name, "unmapped_genres", "тайтлы с unmapped-жанрами", n)
        else:
            s.note("genres.json не найден — unmapped-жанры не проверялись")

    if db.has("content", "franchise_id") and db.has("seasons", "content_id"):
        s.metric("franchises", "франшиз", db.one(
            "SELECT count(DISTINCT franchise_id) FROM content WHERE NOT " + blank("franchise_id")))
        s.table("top_franchises", "Франшизы по числу сезонов (топ-10)", ["franchise_id", "сезонов", "пример"], db.rows(
            f"SELECT c.franchise_id, count(s.id), min({title}) FROM content c JOIN seasons s ON s.content_id = c.id "
            f"WHERE NOT {blank('c.franchise_id')} GROUP BY c.franchise_id ORDER BY 2 DESC, 1 LIMIT 10"))

    if db.has("content", "updated_at"):
        for key, label, order in (("recent", "Недавно обновлённые", "DESC"), ("oldest", "Самые старые записи", "ASC")):
            s.table(key, f"{label} (топ-10)", ["id", "тайтл", "updated_at"], db.rows(
                f"SELECT c.id, {title}, c.updated_at FROM content c ORDER BY c.updated_at {order} NULLS LAST, c.id LIMIT 10"))
    if db.has("content", "created_at"):
        s.metric("added_recent", f"добавлено за {ctx['days']} дн.",
                 db.count("content", "created_at >= now() - make_interval(days => %s)", (ctx["days"],)))

    if db.has("content", "type"):
        for name, severity in (("kodik_id", ERROR), ("shikimori_id", WARNING)):
            if not db.has("content", name):
                continue
            group = (f"FROM content WHERE NOT {blank(name)} GROUP BY type, {name} HAVING count(*) > 1")
            n = s.metric(f"duplicate_{name}", f"дубли {name} (групп)", db.one(f"SELECT count(*) FROM (SELECT 1 {group}) d"))
            if n:
                s.table(f"duplicates_{name}", f"Дубли {name}", ["type", name, "записей", "content.id"], db.rows(
                    f"SELECT type, {name}, count(*), (array_agg(id ORDER BY id))[1:5]::text {group} ORDER BY 3 DESC, 2 LIMIT 10"))
            r.problem(severity, s.name, f"duplicate_{name}", f"дубли {name} в пределах type", n)


# ─── seasons ─────────────────────────────────────────────────────

def seasons(db: Db, s: Section, r: Result, ctx: dict) -> None:
    if not db.has("seasons", "id", "content_id", "season_number"):
        return _missing(s, "таблицы seasons")
    title = _title_expr(db)
    s.metric("total", "всего сезонов", db.count("seasons"))
    s.table("most_seasons", "Тайтлы с несколькими сезонами (топ-10)", ["content.id", "тайтл", "сезонов"], db.rows(
        f"SELECT c.id, {title}, count(*) FROM seasons s JOIN content c ON c.id = s.content_id "
        "GROUP BY c.id HAVING count(*) > 1 ORDER BY 3 DESC, 1 LIMIT 10"))
    if db.has("episodes", "season_id"):
        n = s.metric("without_episodes", "сезонов без эпизодов", db.count(
            "seasons s", "NOT EXISTS (SELECT 1 FROM episodes e WHERE e.season_id = s.id)"))
        r.problem(WARNING, s.name, "empty_seasons", "сезоны без эпизодов", n)
    s.metric("specials", "сезонов №0 (спецвыпуски)", db.count("seasons", "season_number = 0"))
    group = "FROM seasons GROUP BY content_id, season_number HAVING count(*) > 1"
    n = s.metric("duplicates", "дубли (content_id, season_number)", db.one(f"SELECT count(*) FROM (SELECT 1 {group}) d"))
    if n:
        s.table("duplicate_seasons", "Дубли сезонов", ["content_id", "season_number", "строк"],
                db.rows(f"SELECT content_id, season_number, count(*) {group} ORDER BY 3 DESC, 1 LIMIT 10"))
    r.problem(ERROR, s.name, "duplicate_seasons", "дубли сезонов (чинит fix-seasons)", n)
    r.problem(ERROR, s.name, "orphan_seasons", "сезоны без существующего тайтла",
              db.count("seasons c", dangling("seasons", "content_id", "content", required=True)))


# ─── episodes ────────────────────────────────────────────────────

def episodes(db: Db, s: Section, r: Result, ctx: dict) -> None:
    if not db.has("episodes", "id", "season_id", "episode_number"):
        return _missing(s, "таблицы episodes")
    title = _title_expr(db)
    total = s.metric("total", "всего серий", db.count("episodes"))
    s.table("most_episodes", "Тайтлы-рекордсмены (топ-10)", ["content.id", "тайтл", "серий"], db.rows(
        f"SELECT c.id, {title}, count(*) FROM episodes e JOIN seasons s ON s.id = e.season_id "
        "JOIN content c ON c.id = s.content_id GROUP BY c.id ORDER BY 3 DESC, 1 LIMIT 10"))
    if db.has("episodes", "airing_at"):
        dated = "airing_at IS NOT NULL AND airing_at > 0"
        with_date = s.metric("with_airing_at", "с airing_at", db.count("episodes", dated))
        s.metric("without_airing_at", "без airing_at", total - with_date)
        now = "extract(epoch FROM now())"
        s.metric("aired", "вышедшие", db.count("episodes", f"{dated} AND airing_at <= {now}"))
        s.metric("upcoming", "будущие", db.count("episodes", f"airing_at > {now}"))
        if db.has("episodes", "created_at"):
            days = ctx["days"]
            s.table("airing_fill", "Заполненность airing_at по времени добавления серии",
                    ["добавлены", "серий", "с датой", "% с датой"], db.rows(
                        f"SELECT CASE WHEN created_at >= now() - make_interval(days => %s) THEN 'за {int(days)} дн.' "
                        f"ELSE 'раньше' END, count(*), count(*) FILTER (WHERE {dated}), "
                        f"round(100.0 * count(*) FILTER (WHERE {dated}) / count(*), 1) "
                        "FROM episodes GROUP BY 1 ORDER BY 1", (days,)))
    else:
        _missing(s, "episodes.airing_at")
    if db.has("episodes", "player_link"):
        n = s.metric("without_player_link", "без player_link", db.count("episodes", blank("player_link")))
        r.problem(WARNING, s.name, "no_player_link", "серии без player_link", n)
    n = s.metric("orphans", "серии-сироты", db.count(
        "episodes c", dangling("episodes", "season_id", "seasons", required=True)))
    r.problem(ERROR, s.name, "orphan_episodes", "серии без существующего сезона (episode→season)", n)
    r.problem(ERROR, s.name, "duplicate_episodes", "дубли (season_id, episode_number)", db.one(
        "SELECT count(*) FROM (SELECT 1 FROM episodes WHERE season_id IS NOT NULL "
        "GROUP BY season_id, episode_number HAVING count(*) > 1) d"))
    if db.has("episode_sources", "episode_id", "voiceover_id"):
        multi, average = db.rows(
            "SELECT count(*) FILTER (WHERE n > 1), round(avg(n), 2) FROM "
            "(SELECT episode_id, count(DISTINCT voiceover_id) AS n FROM episode_sources GROUP BY episode_id) x")[0]
        s.metric("multi_source", "серий с несколькими озвучками", multi)
        s.metric("avg_voiceovers", "озвучек на серию (среди серий с источниками)", average or 0)
    else:
        _missing(s, "таблицы episode_sources")
    if db.has("content", "next_episode_at"):
        s.table("next_episodes", "Ближайшие серии по расписанию (топ-10)", ["тайтл", "серия", "эфир (UTC)"], db.rows(
            f"SELECT {title}, {'c.next_episode_number' if db.has('content', 'next_episode_number') else 'NULL'}, "
            "to_timestamp(c.next_episode_at) FROM content c "
            "WHERE c.next_episode_at > extract(epoch FROM now()) ORDER BY c.next_episode_at, c.id LIMIT 10"))
    else:
        _missing(s, "content.next_episode_at")


# ─── voiceovers / dubs ───────────────────────────────────────────

def voiceovers(db: Db, s: Section, r: Result, ctx: dict) -> None:
    if not db.has("voiceovers", "id", "title", "slug"):
        return _missing(s, "таблицы voiceovers")
    rows = db.rows("SELECT slug, title FROM voiceovers ORDER BY id")
    s.metric("in_db", "озвучек в БД", len(rows))
    expected = ctx.get("voiceovers")
    if expected is None:
        s.note("voiceovers.json не найден — сравнение пропущено")
    else:
        in_db = {slug for slug, _ in rows}
        absent = sorted(set(expected) - in_db)
        s.metric("in_file", "озвучек в voiceovers.json", len(expected))
        s.metric("not_synced", "есть в файле, нет в БД", len(absent))
        s.metric("outside_file", "есть в БД, нет в файле", len(in_db - set(expected)))
        if absent:
            s.table("not_synced", "Не загружены (sync-voiceovers)", ["slug"], [[v] for v in absent[:20]])
        r.problem(WARNING, s.name, "voiceovers_not_synced", "озвучки из файла не загружены в БД", len(absent))
    if db.has("voiceovers", "kodik_translation_id"):
        without = db.rows("SELECT slug, title FROM voiceovers WHERE kodik_translation_id IS NULL ORDER BY id")
        s.metric("without_kodik_id", "без kodik_translation_id", len(without))
        if without:
            s.table("without_kodik_id", "Без kodik_translation_id", ["slug", "название"], without[:20])
        r.problem(WARNING, s.name, "no_kodik_translation_id", "озвучки без kodik_translation_id", len(without))
    else:
        _missing(s, "voiceovers.kodik_translation_id")
    if not db.has("episode_sources", "episode_id", "voiceover_id"):
        return _missing(s, "таблицы episode_sources")
    s.metric("sources", "источников (episode_sources)", db.count("episode_sources"))
    s.table("distribution", "Серий по озвучкам", ["озвучка", "серий"], db.rows(
        "SELECT v.title, count(DISTINCT x.episode_id) FROM voiceovers v "
        "LEFT JOIN episode_sources x ON x.voiceover_id = v.id GROUP BY v.id ORDER BY 2 DESC, 1 LIMIT 100"))
    n = s.metric("sources_without_voiceover", "источников без озвучки", db.count(
        "episode_sources c", dangling("episode_sources", "voiceover_id", "voiceovers", required=True)))
    r.problem(ERROR, s.name, "sources_without_voiceover", "источники без ссылки на озвучку", n)
    if db.has("episodes", "id"):
        r.problem(ERROR, s.name, "orphan_sources", "источники без существующей серии",
                  db.count("episode_sources c", dangling("episode_sources", "episode_id", "episodes", required=True)))


# ─── users ───────────────────────────────────────────────────────

def users(db: Db, s: Section, r: Result, ctx: dict) -> None:
    if not db.has("users", "id"):
        return _missing(s, "таблицы users")
    s.metric("total", "пользователей", db.count("users"))
    has_email, has_created = db.has("users", "email"), db.has("users", "created_at")
    role_column = next((c for c in ("role", "roles") if db.has("users", c)), None)
    role_table = next((t for t in ("users_roles", "users_role") if db.has(t, "parent_id", "value")), None)
    if has_created:
        s.metric("created_recent", f"создано за {ctx['days']} дн.",
                 db.count("users", "created_at >= now() - make_interval(days => %s)", (ctx["days"],)))
    if role_column:
        s.table("roles", "Роли", ["роль", "пользователей"], db.rows(
            f"SELECT COALESCE({role_column}::text, '—'), count(*) FROM users GROUP BY 1 ORDER BY 2 DESC"))
        without = db.count("users", blank(role_column))
    elif role_table:
        s.table("roles", "Роли", ["роль", "пользователей"], db.rows(
            f"SELECT value::text, count(DISTINCT parent_id) FROM {role_table} GROUP BY 1 ORDER BY 2 DESC"))
        without = db.count("users u", f"NOT EXISTS (SELECT 1 FROM {role_table} x WHERE x.parent_id = u.id)")
    else:
        without = None
        _missing(s, "ролей (users.role / users_roles)")
    if without is not None:
        s.metric("without_role", "без роли", without)
        r.problem(WARNING, s.name, "users_without_role", "пользователи без роли", without)
    if has_email:
        n = s.metric("without_email", "без email", db.count("users", blank("email")))
        r.problem(WARNING, s.name, "users_without_email", "пользователи без email", n)
    login = "email" if has_email else "username" if db.has("users", "username") else None
    if login and has_created:
        s.table("recent", "Последние регистрации", ["id", "логин", "создан"], [
            (uid, mask_login(value), created) for uid, value, created in db.rows(
                f"SELECT id, {login}, created_at FROM users ORDER BY created_at DESC NULLS LAST, id DESC LIMIT 10")])


# ─── media / s3 ──────────────────────────────────────────────────

def media(db: Db, s: Section, r: Result, ctx: dict) -> None:
    if not db.has("media", "id", "filename"):
        return _missing(s, "таблицы media")
    s.metric("records", "записей media", db.count("media"))
    if db.has("media", "filesize"):
        s.metric("db_bytes", "суммарный размер по БД, МБ",
                 round(float(db.one("SELECT COALESCE(sum(filesize), 0) FROM media")) / 1048576, 1))
    refs = [c for c in ("poster_id", "backdrop_id") if db.has("content", c)]
    if refs:
        def used(column: str) -> str:
            return f"EXISTS (SELECT 1 FROM content c WHERE c.{column} = m.id)" if column in refs else "false"
        size = "COALESCE(sum(m.filesize), 0)" if db.has("media", "filesize") else "0"
        s.table("by_type", "Media по использованию", ["тип", "записей", "МБ"], db.rows(
            f"SELECT CASE WHEN {used('poster_id')} THEN 'poster' WHEN {used('backdrop_id')} THEN 'backdrop' "
            f"ELSE 'не привязана' END, count(*), round({size} / 1048576.0, 1) FROM media m GROUP BY 1 ORDER BY 1"))
    group = (f"FROM (SELECT substring(filename FROM '{ASSET_RE}') AS k FROM media) x "
             "WHERE k IS NOT NULL GROUP BY k HAVING count(*) > 1")
    n = s.metric("duplicate_assets", "дубли по asset-<sha256>", db.one(f"SELECT count(*) FROM (SELECT 1 {group}) d"))
    if n:
        s.table("duplicate_assets", "Одно содержимое — несколько media", ["ключ", "строк"],
                db.rows(f"SELECT 'media/' || k, count(*) {group} ORDER BY 2 DESC, 1 LIMIT 10"))
    r.problem(WARNING, s.name, "duplicate_assets", "дубли media по содержимому", n)
    _registry(db, s, r)
    if ctx.get("s3"):
        _bucket(db, s, r, *ctx["s3"])
    else:
        s.note("бакет не проверялся (добавьте --s3)")


def _registry(db: Db, s: Section, r: Result) -> None:
    table = "pipeline_media_assets"
    if not db.has(table, "status", "last_error", "updated_at"):
        return s.note(f"таблицы {table} нет — стадии posters не запускались")
    s.table("registry_status", "Стадии posters", ["тип", "статус", "count"],
            db.rows(f"SELECT kind, status, count(*) FROM {table} GROUP BY 1, 2 ORDER BY 1, 2"))
    failed = s.metric("registry_failed", "в failed", db.count(table, "status = 'failed'"))
    stuck = s.metric("registry_stuck", "незавершённых дольше суток", db.count(
        table, "status IN ('pending', 'uploaded', 'registered') AND updated_at < now() - interval '1 day'"))
    if failed:
        s.table("registry_errors", "Повторяющиеся ошибки (топ-10)", ["причина", "count"], db.rows(
            "SELECT left(regexp_replace(regexp_replace(last_error, 'https?://[^ ]+', '<url>', 'g'), "
            "'[0-9]{4,}', 'N', 'g'), 120), count(*) "
            f"FROM {table} WHERE status = 'failed' AND last_error IS NOT NULL GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 10"))
    r.problem(WARNING, s.name, "registry_failed", "картинки в статусе failed (posters --stage retry)", failed)
    r.problem(WARNING, s.name, "registry_stuck", "картинки застряли в pipeline_media_assets", stuck)


def key_candidates(filename: str, url: str | None, prefix: str | None, public_url: str) -> list[str]:
    """Возможные ключи объекта для строки media: из url, из prefix, из filename."""
    keys = []
    if url and public_url and url.startswith(public_url + "/"):
        keys.append(unquote(url[len(public_url) + 1:].split("?")[0]))
    if prefix:
        keys.append(f"{prefix.strip('/')}/{filename}")
    return keys + [filename, f"media/{filename}"]


def _bucket(db: Db, s: Section, r: Result, client, cfg) -> None:
    try:
        objects: dict[str, int] = {}
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=cfg.bucket):
            for item in page.get("Contents") or []:
                objects[item["Key"]] = item["Size"]
    except Exception as exc:  # noqa: BLE001
        s.note(f"бакет недоступен: {type(exc).__name__}: {str(exc)[:200]}")
        r.problem(ERROR, s.name, "s3_unavailable", "не удалось прочитать бакет S3")
        return
    s.metric("objects", "объектов в бакете", len(objects))
    s.metric("bucket_mb", "объём бакета, МБ", round(sum(objects.values()) / 1048576, 1))
    s.table("largest", "Самые большие объекты (топ-10)", ["ключ", "КБ"], [
        (key, round(size / 1024)) for key, size in sorted(objects.items(), key=lambda kv: (-kv[1], kv[0]))[:10]])

    present = db.columns.get("media", set())
    optional = [c for c in ("url", "prefix") if c in present]
    variants = sorted(c for c in present if c.startswith("sizes_") and c.endswith("_filename"))
    referenced: set[str] = set()
    missing: list[tuple] = []
    missing_total = 0
    for row in db.paged("media", ["filename", *optional, *variants]):
        media_id, filename = row[0], row[1]
        extra = dict(zip(optional, row[2:2 + len(optional)]))
        if filename:
            keys = key_candidates(filename, extra.get("url"), extra.get("prefix"), cfg.public_url)
            found = [k for k in keys if k in objects]
            referenced.update(found)
            if not found:
                missing_total += 1
                if len(missing) < 10:
                    missing.append((media_id, filename))
        for variant in row[2 + len(optional):]:  # миниатюры Payload — не сироты
            if variant:
                referenced.update(key_candidates(variant, None, extra.get("prefix"), cfg.public_url))
    if db.has("pipeline_media_assets", "object_key"):  # загружено, но ещё не зарегистрировано
        referenced.update(k for (k,) in db.rows(
            "SELECT object_key FROM pipeline_media_assets WHERE status = 'uploaded' AND object_key IS NOT NULL"))
    orphans = sorted(set(objects) - referenced)
    s.metric("media_without_object", "media без объекта в бакете", missing_total)
    s.metric("orphan_objects", "объектов без записи media", len(orphans))
    if missing:
        s.table("missing_objects", "media без объекта (первые 10)", ["media.id", "filename"], missing)
    if orphans:
        s.table("orphan_objects", "Объекты-сироты (первые 10)", ["ключ", "КБ"],
                [(k, round(objects[k] / 1024)) for k in orphans[:10]])
    r.problem(ERROR, s.name, "media_without_object", "записи media без файла в бакете", missing_total)
    r.problem(WARNING, s.name, "orphan_objects", "объекты-сироты в бакете", len(orphans))


# ─── schedule ────────────────────────────────────────────────────

def schedule(db: Db, s: Section, r: Result, ctx: dict) -> None:
    path = ctx["state_path"]
    try:
        with open(path, encoding="utf-8") as f:
            state = json.load(f)
        if not isinstance(state, dict):
            raise ValueError("ожидался JSON-объект")
    except FileNotFoundError:
        state = None
        s.note(f"{path} нет — sync-schedule ещё не запускался")
    except (OSError, ValueError) as exc:
        state = None
        s.note(f"{path} не читается: {exc}")
        r.problem(WARNING, s.name, "bad_state_file", "файл состояния расписания повреждён")
    if state is not None:
        entries = [v for v in state.values() if isinstance(v, dict)]
        s.metric("in_state", "тайтлов в состоянии", len(entries))
        s.metric("with_missing", "с missing > 0", sum((v.get("missing") or 0) > 0 for v in entries))
        s.metric("rechecked", "перепроверено (проверок > 1)", sum((v.get("checks") or 0) > 1 for v in entries))
        last = max((v.get("checkedAt") or 0 for v in entries), default=0)
        s.metric("last_checked", "последняя проверка (UTC)",
                 datetime.fromtimestamp(last, timezone.utc) if last else "—")
        if db.has("content", "shikimori_id") and db.has("episodes", "airing_at") and db.has("seasons", "content_id"):
            absent = [(cid, name) for cid, name, mal in db.rows(
                f"SELECT c.id, {_title_expr(db)}, btrim(c.shikimori_id::text) FROM content c WHERE EXISTS "
                "(SELECT 1 FROM seasons s JOIN episodes e ON e.season_id = s.id "
                "WHERE s.content_id = c.id AND e.airing_at > 0) ORDER BY c.id") if mal and mal not in state]
            s.metric("dated_not_in_state", "с airing_at, но не в состоянии", len(absent))
            if absent:
                s.table("dated_not_in_state", "Нестыковки (первые 10)", ["content.id", "тайтл"], absent[:10])
            r.problem(WARNING, s.name, "schedule_mismatch", "тайтлы с датами вне schedule-state", len(absent))
    column = status_column()
    if db.has("content", column, "next_episode_at"):
        where = f"c.{column} = %s AND c.next_episode_at IS NULL"
        n = s.metric("ongoing_without_next", "ongoing без next_episode_at", db.count("content c", where, (ONGOING,)))
        if n:
            s.table("ongoing_without_next", "Онгоинги без расписания (первые 10)", ["content.id", "тайтл"], db.rows(
                f"SELECT c.id, {_title_expr(db)} FROM content c WHERE {where} ORDER BY c.id LIMIT 10", (ONGOING,)))
        r.problem(WARNING, s.name, "ongoing_without_next", "онгоинги без расписания", n)
    else:
        _missing(s, f"content.{column} / next_episode_at")


def _links(db: Db, r: Result) -> None:
    if db.has("content_rels", "parent_id", "genres_id") and db.has("genres", "id"):
        r.problem(ERROR, "content", "broken_genre_links", "content_rels указывает на несуществующий жанр",
                  db.count("content_rels c", dangling("content_rels", "genres_id", "genres")))


RUNNERS = {"content": content, "seasons": seasons, "episodes": episodes, "voiceovers": voiceovers,
           "users": users, "media": media, "schedule": schedule}


def run_checks(db: Db, wanted: list[str] | None = None, *, days: int = 7, state_path: str = "data/schedule-state.json",
               genres: list[str] | None = None, voiceover_slugs: list[str] | None = None,
               s3: tuple | None = None) -> Result:
    """wanted — секции к показу (None = все). health требует проверить все секции."""
    selected = [ALIASES.get(n, n) for n in wanted] if wanted else list(SECTIONS)
    to_run = list(RUNNERS) if "health" in selected else [n for n in RUNNERS if n in selected]
    ctx = {"days": days, "state_path": state_path, "genres": genres, "voiceovers": voiceover_slugs, "s3": s3}
    result = Result()
    started = time.monotonic()
    for name in to_run:
        section = Section(name)
        try:
            RUNNERS[name](db, section, result, ctx)
            if name == "content":
                _links(db, result)
        except Exception as exc:  # noqa: BLE001 — одна секция не должна ронять остальные
            section.note(f"секция не выполнена: {type(exc).__name__}: {str(exc)[:200]}")
            result.problem(ERROR, name, "section_failed", f"секция {name} не выполнена")
        if name in selected:
            result.sections[name] = section
    if "health" in selected:
        health = result.sections["health"] = Section("health")
        errors, warnings = result.totals()
        health.metric("verdict", "вердикт", result.verdict)
        health.metric("errors", "проблем уровня ERROR", errors)
        health.metric("warnings", "проблем уровня WARNING", warnings)
        health.metric("seconds", "проверка заняла, с", round(time.monotonic() - started, 2))
    return result


def to_dict(result: Result, *, days: int) -> dict[str, Any]:
    errors, warnings = result.totals()
    return {
        "verdict": result.verdict, "exit_code": 1 if errors else 0,
        "counts": {"errors": errors, "warnings": warnings}, "days": days,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "sections": {name: {
            "metrics": {key: value for key, _, value in sec.metrics},
            "tables": {t["key"]: [dict(zip(t["columns"], row)) for row in t["rows"]] for t in sec.tables},
            "notes": sec.notes,
        } for name, sec in result.sections.items()},
        "problems": [vars(p) for p in result.sorted_problems()],
    }
