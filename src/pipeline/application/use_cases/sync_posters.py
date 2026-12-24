"""
Шаг 3: скачивание постеров (posterUrl из data/kodik.json) и первого
скриншота (screenshots[0] -> фон backdrop) и загрузка в S3/MinIO, с привязкой
media-записей к content / _content_v в Postgres.

Установка: pip install -r requirements.txt
Запуск: python pipeline.py posters data/kodik.json
"""

from __future__ import annotations

import argparse
import hashlib
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

from botocore.exceptions import BotoCoreError, ClientError

from pipeline.infrastructure.storage import media_storage as s3_client
from pipeline.infrastructure.http.image_downloader import DEFAULT_MAX_BYTES, download_image
from config.settings import S3Config, database_url
from pipeline.infrastructure.database.connection import table_columns, transaction
from pipeline.infrastructure.storage.json_files import load_json
from pipeline.infrastructure.database.repositories.seo import SeoSupport, detect_seo_support, set_seo_image
from pipeline.domain.text import slugify

POSTER_URL_FIELD = "posterUrl"
SCREENSHOTS_FIELD = "screenshots"  # первый кадр -> content.backdrop
S3_PREFIX = ""  # опциональный префикс ключа в бакете
DEFAULT_WORKERS = 4  # сколько картинок качать и заливать одновременно
BATCH_SIZE = 100  # записей в одной пачке предзагрузки
IMAGE_EXTS = ("jpg", "png", "webp", "gif")


@dataclass
class StoredImage:
    filename: str
    object_key: str
    mime_type: str
    size: int
    width: int
    height: int


def fetch_and_upload(url: str, stem: str, s3, cfg: S3Config, *, timeout: int, retries: int, max_bytes: int) -> StoredImage:
    """Скачать и залить в S3. Без обращений к БД, поэтому безопасно в потоке."""
    data, mime_type, width, height = download_image(url, retries=retries, timeout=timeout, max_bytes=max_bytes)
    ext = "jpg" if mime_type == "image/jpeg" else mime_type.split("/")[1]
    digest = hashlib.sha256(data).hexdigest()
    filename = f"{stem}-{digest[:16]}.{ext}"
    object_key = f"{S3_PREFIX}/{filename}" if S3_PREFIX else filename
    s3.put_object(Bucket=cfg.bucket, Key=object_key, Body=data, ContentType=mime_type)
    return StoredImage(filename, object_key, mime_type, len(data), width, height)


def prefetch_images(
    cur, records: list[dict[str, Any]], s3, cfg: S3Config, pool: ThreadPoolExecutor,
    poster_col: str | None, *, refresh: bool, **opts: int,
) -> dict[str, Future]:
    """Двумя запросами выясняет, каких картинок не хватает, и ставит их в очередь.
    Ключ результата — имя файла без расширения."""
    cur.execute(
        f"SELECT kodik_id, title_en, {poster_col or 'NULL'}, backdrop_id FROM content "
        "WHERE kodik_id = ANY(%s) OR title_en = ANY(%s) ORDER BY id",
        (
            [str(r["kodikId"]) for r in records if r.get("kodikId")],
            [r["titleEn"] for r in records if not r.get("kodikId") and r.get("titleEn")],
        ),
    )
    by_kodik: dict[str, tuple] = {}
    by_title: dict[str, tuple] = {}
    for kodik_id, title_en, poster, backdrop in cur.fetchall():
        by_kodik.setdefault(str(kodik_id), (poster, backdrop))
        by_title.setdefault(title_en, (poster, backdrop))

    stems = [slugify(r["slug"]) for r in records if r.get("slug")]
    cur.execute("SELECT filename FROM media WHERE filename = ANY(%s)", ([f"{s}.{e}" for s in stems for e in IMAGE_EXTS],))
    known = {row[0] for row in cur.fetchall()}

    jobs: dict[str, Future] = {}

    def submit(url: str, stem: str) -> None:
        if stem not in jobs:
            jobs[stem] = pool.submit(fetch_and_upload, url, stem, s3, cfg, **opts)

    for rec in records:
        if not rec.get("titleEn") or not rec.get("slug"):
            continue
        row = by_kodik.get(str(rec["kodikId"])) if rec.get("kodikId") else by_title.get(rec["titleEn"])
        if row is None:
            continue
        poster, backdrop = row
        stem = slugify(rec["slug"])
        url = rec.get(POSTER_URL_FIELD)
        if url and (refresh or (not poster and not any(f"{stem}.{e}" in known for e in IMAGE_EXTS))):
            submit(url, stem)
        shot = first_screenshot_url(rec)
        if shot and not backdrop:
            submit(shot, f"{stem}-backdrop")
    return jobs


def build_media_insert(media_cols: set[str], values: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Собирает INSERT только из полей, которые реально есть в таблице
    media (схема может отличаться между проектами Payload)."""
    cols = [c for c in values if c in media_cols]
    vals = {c: values[c] for c in cols}
    col_names = ", ".join(cols)
    placeholders = ", ".join(f"%({c})s" for c in cols)
    return f"INSERT INTO media ({col_names}) VALUES ({placeholders}) RETURNING id;", vals


def find_content_for_media(cur, rec: dict[str, Any], column: str) -> tuple[int, int | None] | None:
    """(content.id, текущее значение column). Ищем по kodik_id: title_en не уникален."""
    if rec.get("kodikId"):
        cur.execute(f"SELECT id, {column} FROM content WHERE kodik_id = %s ORDER BY id LIMIT 1", (str(rec["kodikId"]),))
    else:
        cur.execute(f"SELECT id, {column} FROM content WHERE title_en = %s ORDER BY id LIMIT 1", (rec["titleEn"],))
    return cur.fetchone()


def process_record(
    cur, rec: dict[str, Any], s3, cfg: S3Config, media_cols: set[str], poster_cols: list[str],
    seo_support: SeoSupport | None = None, *, version_cols: set[str] | None = None,
    refresh: bool = False, timeout: int = 30, retries: int = 4, max_bytes: int = DEFAULT_MAX_BYTES,
    jobs: dict[str, Future] | None = None,
) -> str:
    """Постер одной записи. Статусы:
    'ok' | 'exists' | 'has_poster' | 'no_url' | 'no_content' | 'error'.

    Уже заполненный постер не перекачивается и не перезаписывается (кроме refresh=True).
    """
    poster_url = rec.get(POSTER_URL_FIELD)
    title_en, slug = rec.get("titleEn"), rec.get("slug")
    if not poster_url:
        return "no_url"
    if not title_en or not slug:
        return "no_content"
    if version_cols is None:
        version_cols = table_columns(cur, "_content_v")
    poster_col = "poster_id" if "poster_id" in poster_cols else (poster_cols[0] if poster_cols else None)

    row = find_content_for_media(cur, rec, poster_col or "NULL")
    if not row:
        print(f"  [SKIP] {title_en}: нет в БД")
        return "no_content"
    content_id, current = row
    if current and not refresh:
        if seo_support is not None:
            set_seo_image(cur, content_id, current, seo_support)
        return "has_poster"

    stem = slugify(slug)
    media_row = None
    if not refresh:
        names = [f"{stem}.{ext}" for ext in ("jpg", "png", "webp", "gif")]
        cur.execute("SELECT id FROM media WHERE filename = ANY(%s) LIMIT 1", (names,))
        media_row = cur.fetchone()

    if media_row:
        media_id, status = media_row[0], "exists"
    else:
        try:
            job = (jobs or {}).get(stem)
            image = job.result() if job else fetch_and_upload(
                poster_url, stem, s3, cfg, timeout=timeout, retries=retries, max_bytes=max_bytes)
        except (BotoCoreError, ClientError) as e:
            print(f"  [ERR] {title_en}: S3 — {e}")
            return "error"
        except Exception as e:  # noqa: BLE001
            print(f"  [ERR] {title_en}: скачивание — {e}")
            return "error"
        filename = image.filename

    cur.execute("SAVEPOINT sp1")
    try:
        if not media_row:
            values = {
                "filename": filename, "mime_type": image.mime_type, "filesize": image.size,
                "width": image.width or None, "height": image.height or None,
                "url": f"{cfg.public_url}/{image.object_key}",
                "alt": (rec.get("titleRu") or title_en)[:255],
            }
            cur.execute("SELECT id FROM media WHERE filename = %s", (filename,))
            found = cur.fetchone()
            if found:  # refresh: файл в S3 заменён, обновляем метаданные
                media_id, status = found[0], "exists"
                fields = [k for k in ("filesize", "width", "height", "mime_type") if k in media_cols]
                if fields:
                    cur.execute(
                        f"UPDATE media SET {', '.join(f'{k} = %({k})s' for k in fields)} WHERE id = %(id)s",
                        {**values, "id": media_id},
                    )
            else:
                sql, params = build_media_insert(media_cols, values)
                cur.execute(sql, params)
                media_id, status = cur.fetchone()[0], "ok"
                print(f"  [OK] {title_en}: media.id={media_id}, {filename} ({image.width}x{image.height})")

        if poster_col:
            cur.execute(
                f"UPDATE content SET {poster_col} = %s, updated_at = now() WHERE id = %s",
                (media_id, content_id),
            )
        if "version_poster_id" in version_cols:
            cur.execute("UPDATE _content_v SET version_poster_id = %s WHERE parent_id = %s", (media_id, content_id))
        if seo_support is not None:
            set_seo_image(cur, content_id, media_id, seo_support)
        cur.execute("RELEASE SAVEPOINT sp1")
        return status
    except Exception as e:  # noqa: BLE001
        cur.execute("ROLLBACK TO SAVEPOINT sp1")
        print(f"  [ERR] {title_en}: БД — {e}")
        return "error"


def first_screenshot_url(rec: dict[str, Any]) -> str | None:
    """Первый валидный http(s)-URL из rec['screenshots'] (material_data.screenshots)."""
    shots = rec.get(SCREENSHOTS_FIELD) or []
    if not isinstance(shots, list):
        return None
    for url in shots:
        if isinstance(url, str) and urlparse(url.strip()).scheme.lower() in {"http", "https"}:
            return url.strip()
    return None


def process_backdrop(
    cur,
    rec: dict[str, Any],
    s3,
    cfg: S3Config,
    media_cols: set[str],
    *,
    timeout: int = 30,
    retries: int = 4,
    max_bytes: int = DEFAULT_MAX_BYTES,
    jobs: dict[str, Future] | None = None,
) -> str:
    """Первый скриншот из API -> S3/media -> content.backdrop_id (+ версии).

    Заполняет только ПУСТОЙ backdrop: выбранный редактором фон не перезаписывается.
    Статусы: 'ok' | 'exists' | 'has_backdrop' | 'no_url' | 'no_content' | 'error'.
    """
    url = first_screenshot_url(rec)
    if not url:
        return "no_url"
    title_en = rec.get("titleEn")
    title_ru = rec.get("titleRu")
    slug = rec.get("slug")
    if not title_en or not slug:
        return "no_content"

    # Сначала БД: если запись не найдена или фон уже есть — ничего не скачиваем.
    kodik_id = rec.get("kodikId")
    if kodik_id:
        cur.execute("SELECT id, backdrop_id FROM content WHERE kodik_id = %(k)s", {"k": kodik_id})
    else:
        cur.execute("SELECT id, backdrop_id FROM content WHERE title_en = %(t)s", {"t": title_en})
    row = cur.fetchone()
    if not row:
        print(f"  [SKIP] {title_en}: нет в БД")
        return "no_content"
    content_id, current_backdrop = row
    if current_backdrop:
        return "has_backdrop"

    stem = f"{slugify(slug)}-backdrop"
    try:
        job = (jobs or {}).get(stem)
        image = job.result() if job else fetch_and_upload(
            url, stem, s3, cfg, timeout=timeout, retries=retries, max_bytes=max_bytes)
    except (BotoCoreError, ClientError) as e:
        print(f"  [ERR] {title_en}: S3 (backdrop) — {e}")
        return "error"
    except Exception as e:  # noqa: BLE001
        print(f"  [ERR] {title_en}: скачивание скриншота — {e}")
        return "error"
    filename = image.filename

    cur.execute("SAVEPOINT sp_backdrop")
    try:
        cur.execute("SELECT id FROM media WHERE filename = %(f)s", {"f": filename})
        found = cur.fetchone()
        media_exists = found is not None
        if media_exists:
            media_id = found[0]
        else:
            alt_text = f"Кадр: {title_ru or title_en}"
            if len(alt_text) > 255:
                alt_text = alt_text[:252] + "..."
            sql, params = build_media_insert(
                media_cols,
                {
                    "filename": filename,
                    "mime_type": image.mime_type,
                    "filesize": image.size,
                    "width": image.width or None,
                    "height": image.height or None,
                    "url": f"{cfg.public_url}/{image.object_key}",
                    "alt": alt_text,
                },
            )
            cur.execute(sql, params)
            media_id = cur.fetchone()[0]
            print(f"  [OK] {title_en}: backdrop media.id={media_id}, {filename} ({image.width}x{image.height})")

        cur.execute(
            "UPDATE content SET backdrop_id = %(m)s, updated_at = now() "
            "WHERE id = %(c)s AND backdrop_id IS NULL",
            {"m": media_id, "c": content_id},
        )
        cur.execute(
            "UPDATE _content_v SET version_backdrop_id = COALESCE(version_backdrop_id, %(m)s) "
            "WHERE parent_id = %(c)s",
            {"m": media_id, "c": content_id},
        )
        cur.execute("RELEASE SAVEPOINT sp_backdrop")
        return "exists" if media_exists else "ok"
    except Exception as e:  # noqa: BLE001
        cur.execute("ROLLBACK TO SAVEPOINT sp_backdrop")
        print(f"  [ERR] {title_en}: БД (backdrop) — {e}")
        return "error"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Загружает постеры в S3/MinIO и привязывает их к content")
    parser.add_argument("merged", help="JSON из Kodik API")
    parser.add_argument("--timeout", type=int, default=30, help="таймаут скачивания постера, секунд")
    parser.add_argument("--retries", type=int, default=4, help="количество повторов скачивания")
    parser.add_argument("--max-bytes", type=int, default=DEFAULT_MAX_BYTES, help="максимальный размер одного изображения")
    parser.add_argument("--refresh", action="store_true", help="перекачать и заменить уже заполненные постеры")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help="параллельных загрузок")
    args = parser.parse_args(argv)
    if args.workers < 1:
        parser.error("--workers должен быть >= 1")
    return args


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    cfg = S3Config.from_env()
    s3 = s3_client.build_client(cfg, max_connections=max(args.workers, 10))

    print("\nПроверка подключения к S3...")
    try:
        s3.head_bucket(Bucket=cfg.bucket)
        print("OK: бакет доступен\n")
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        raise SystemExit(f"ОШИБКА подключения к S3: {code} — {e}")

    records = load_json(args.merged)

    counts = {"ok": 0, "exists": 0, "has_poster": 0, "no_url": 0, "no_content": 0, "error": 0}
    backdrops = {"ok": 0, "exists": 0, "has_backdrop": 0, "no_url": 0, "no_content": 0, "error": 0}

    with transaction(database_url()) as conn:
        with conn.cursor() as cur:
            media_cols = table_columns(cur, "media")
            version_cols = table_columns(cur, "_content_v")
            seo_support = detect_seo_support(cur)
            print(f"Колонки media: {sorted(media_cols)}")

            cur.execute(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'content' AND table_schema = 'public'
                  AND column_name LIKE '%poster%'
                """
            )
            poster_cols = [row[0] for row in cur.fetchall()]
            if not poster_cols:
                print("ВНИМАНИЕ: в таблице content нет колонки poster. poster_id не будет обновлён.")
            else:
                print(f"Колонки постера в content: {poster_cols}")

            opts = {"timeout": args.timeout, "retries": args.retries, "max_bytes": args.max_bytes}
            poster_col = "poster_id" if "poster_id" in poster_cols else (poster_cols[0] if poster_cols else None)
            records = list(records)
            conn.commit()

            pool = ThreadPoolExecutor(max_workers=args.workers)
            try:
                for start in range(0, len(records), BATCH_SIZE):
                    batch = records[start:start + BATCH_SIZE]
                    jobs = prefetch_images(cur, batch, s3, cfg, pool, poster_col, refresh=args.refresh, **opts)
                    conn.commit()
                    for rec in batch:
                        status = process_record(cur, rec, s3, cfg, media_cols, poster_cols, seo_support, version_cols=version_cols, refresh=args.refresh, jobs=jobs, **opts)
                        counts[status] = counts.get(status, 0) + 1
                        b_status = process_backdrop(cur, rec, s3, cfg, media_cols, jobs=jobs, **opts)
                        backdrops[b_status] = backdrops.get(b_status, 0) + 1
                        conn.commit()  # сбой на 900-й записи не откатывает первые 899
                    print(f"Обработано {start + len(batch)}/{len(records)}")
            finally:
                pool.shutdown(cancel_futures=True)

    uploaded = counts["ok"] + counts["exists"]
    print(
        f"\nГотово: загружено={uploaded}, "
        f"уже были={counts['has_poster']}, "
        f"без URL={counts['no_url']}, "
        f"без content={counts['no_content']}, "
        f"ошибок={counts['error']}"
    )
    print(
        f"Фоны (скриншоты): загружено={backdrops['ok'] + backdrops['exists']}, "
        f"уже были={backdrops['has_backdrop']}, "
        f"без скриншотов={backdrops['no_url']}, "
        f"ошибок={backdrops['error']}"
    )


if __name__ == "__main__":
    main()
