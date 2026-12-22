"""
Шаг 3: скачивание постеров (posterUrl из data/kodik.json) и первого
скриншота (screenshots[0] -> фон backdrop) и загрузка в S3/MinIO, с привязкой
media-записей к content / _content_v в Postgres.

Установка: pip install -r requirements.txt
Запуск: python pipeline.py posters data/kodik.json
"""

from __future__ import annotations

import argparse
import http.client
import io
import random
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from botocore.exceptions import BotoCoreError, ClientError

from . import s3_client
from .config import S3Config, database_url
from .db import table_columns, transaction
from .json_io import load_json
from .revalidate import notify_frontend
from .seo import SeoSupport, detect_seo_support, set_seo_image
from .text_utils import slugify

try:
    from PIL import Image

    HAS_PIL = True
except ImportError:
    HAS_PIL = False

POSTER_URL_FIELD = "posterUrl"
SCREENSHOTS_FIELD = "screenshots"  # первый кадр -> content.backdrop
POSTER_BASE_URL = ""  # если posterUrl приходит относительным путём
S3_PREFIX = ""  # опциональный префикс ключа в бакете
DEFAULT_MAX_BYTES = 10 * 1024 * 1024
DEFAULT_WORKERS = 8
BATCH_SIZE = 100  # после каждой пачки изменения фиксируются в БД
COMMIT_EVERY = 25
MAX_S3_ERRORS_IN_ROW = 10  # дальше считаем, что хранилище недоступно
MAX_SCREENSHOTS_TRIED = 3
EXTENSIONS = ("jpg", "png", "webp", "gif", "avif")
RETRY_HTTP_CODES = {408, 425, 429, 500, 502, 503, 504}


def _detect_image(data: bytes) -> tuple[str, int, int]:
    """(формат, ширина, высота) по содержимому файла. ValueError — не картинка
    или файл повреждён."""
    if not data:
        raise ValueError("Пустой файл")
    if not HAS_PIL:
        if data[:3] == b"\xff\xd8\xff":
            return "jpeg", 0, 0
        if data[:8] == b"\x89PNG\r\n\x1a\n":
            return "png", 0, 0
        if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
            return "webp", 0, 0
        if data[:6] in (b"GIF87a", b"GIF89a"):
            return "gif", 0, 0
        raise ValueError("Содержимое не похоже на картинку")
    try:
        with Image.open(io.BytesIO(data)) as img:
            fmt = (img.format or "").lower()
            width, height = img.size
            img.load()  # обрезанный файл откроется, но не декодируется
    except Exception as e:  # noqa: BLE001 - Pillow бросает разные типы
        raise ValueError(f"Картинка повреждена или не распознана: {e}") from e
    if fmt == "mpo":  # JPEG с несколькими кадрами (камеры/смартфоны)
        fmt = "jpeg"
    if fmt not in {"jpeg", "png", "webp", "gif", "avif"}:
        raise ValueError(f"Неподдерживаемый формат картинки: {fmt or 'неизвестен'}")
    return fmt, width, height


def download_image(url: str, retries: int = 3, timeout: int = 30, max_bytes: int = DEFAULT_MAX_BYTES) -> tuple[bytes, str, int, int]:
    """Скачивает и проверяет картинку. Повторяются только временные ошибки
    (сеть, 408/429/5xx, оборванный ответ); 404 и «не картинка» — сразу ошибка."""
    if url.startswith("//"):
        url = "https:" + url
    if POSTER_BASE_URL and url.startswith("/"):
        url = POSTER_BASE_URL.rstrip("/") + url

    scheme = urlparse(url).scheme.lower()
    if scheme not in {"http", "https"}:
        raise ValueError(f"Неподдерживаемая схема URL постера: {scheme or 'отсутствует'}")
    if max_bytes <= 0:
        raise ValueError("max_bytes должен быть > 0")
    if retries < 0:
        raise ValueError("retries не может быть отрицательным")
    if timeout <= 0:
        raise ValueError("timeout должен быть > 0")

    for attempt in range(retries + 1):
        # Сетевые сбои, включая TLS/SSL handshake timeout, часто кратковременны.
        # Небольшой jitter не даёт всем workers повторять запрос одновременно.
        wait = min(30, 2 ** (attempt + 1))
        try:
            req = Request(url, headers={"User-Agent": "Mozilla/5.0", "Accept": "image/*"})
            with urlopen(req, timeout=timeout) as resp:
                content_type = resp.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
                if content_type.startswith("text/") or content_type == "application/json":
                    raise ValueError(f"Не картинка: Content-Type={content_type}")
                raw_length = resp.headers.get("Content-Length") or ""
                expected = int(raw_length) if raw_length.isdigit() else None
                if expected is not None and expected > max_bytes:
                    raise ValueError(f"Изображение слишком большое: {expected} байт > {max_bytes}")
                chunks: list[bytes] = []
                total = 0
                while True:
                    chunk = resp.read(min(1024 * 256, max_bytes - total + 1))
                    if not chunk:
                        break
                    chunks.append(chunk)
                    total += len(chunk)
                    if total > max_bytes:
                        raise ValueError(f"Изображение слишком большое: > {max_bytes} байт")
                if expected is not None and total < expected:
                    raise ConnectionError(f"Ответ оборван: {total} из {expected} байт")
                data = b"".join(chunks)
            fmt, width, height = _detect_image(data)
            return data, f"image/{fmt}", width, height
        except HTTPError as e:
            if e.code not in RETRY_HTTP_CODES or attempt >= retries:
                raise
            retry_after = (e.headers.get("Retry-After") or "") if e.headers else ""
            if retry_after.isdigit():
                wait = min(30, int(retry_after))
        except (OSError, http.client.HTTPException):
            # urllib.error.URLError (в том числе SSL handshake timeout) наследуется
            # от OSError. Повторяем такие временные сетевые ошибки.
            if attempt >= retries:
                raise
        time.sleep(wait + random.uniform(0, 1.5))

    raise AssertionError("unreachable")


def build_media_insert(media_cols: set[str], values: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Собирает INSERT только из полей, которые реально есть в таблице
    media (схема может отличаться между проектами Payload)."""
    cols = [c for c in values if c in media_cols]
    vals = {c: values[c] for c in cols}
    col_names = ", ".join(cols)
    placeholders = ", ".join(f"%({c})s" for c in cols)
    return f"INSERT INTO media ({col_names}) VALUES ({placeholders}) RETURNING id;", vals


def _is_url(url: Any) -> bool:
    return isinstance(url, str) and (
        url.strip().startswith("//") or urlparse(url.strip()).scheme.lower() in {"http", "https"}
    )


def poster_urls(rec: dict[str, Any]) -> list[str]:
    """Основной постер и запасные (если основной не скачался)."""
    candidates = [rec.get(POSTER_URL_FIELD), *(rec.get("posterFallbackUrls") or [])]
    return list(dict.fromkeys(u.strip() for u in candidates if isinstance(u, str) and u.strip()))


def screenshot_urls(rec: dict[str, Any]) -> list[str]:
    shots = rec.get(SCREENSHOTS_FIELD) or []
    if not isinstance(shots, list):
        return []
    return list(dict.fromkeys(u.strip() for u in shots if _is_url(u)))


def first_screenshot_url(rec: dict[str, Any]) -> str | None:
    """Первый валидный http(s)-URL из rec['screenshots'] (material_data.screenshots)."""
    urls = screenshot_urls(rec)
    return urls[0] if urls else None


@dataclass
class Job:
    kind: str  # "poster" | "backdrop"
    title: str
    alt: str
    content_id: int
    stem: str  # имя файла без расширения
    urls: list[str]
    column: str | None  # content.<column>
    media_id: int | None = None  # уже есть запись media
    filename: str | None = None
    replace: bool = False  # --refresh / --repair: перезалить файл


@dataclass
class Result:
    filename: str = ""
    mime_type: str = ""
    size: int = 0
    width: int = 0
    height: int = 0
    error: str = ""
    error_kind: str = ""  # "download" | "s3"


def _object_key(filename: str) -> str:
    return f"{S3_PREFIX}/{filename}" if S3_PREFIX else filename


def _find_content(cur, rec: dict[str, Any], column: str | None):
    """(id, текущая картинка, slug) тайтла. Приоритет: kodik_id, затем тот же
    shikimori_id, затем title_en у записей без kodik_id (title_en не уникален)."""
    kodik_id = rec.get("kodikId")
    shikimori_id = rec.get("shikimoriId")
    cur.execute(
        f"SELECT id, {column or 'NULL'}, slug FROM content WHERE kodik_id = %(k)s "
        "OR (shikimori_id = %(s)s AND type::text = %(type)s) "
        "OR (title_en = %(t)s AND COALESCE(kodik_id, '') = '' "
        "AND (%(type)s::text IS NULL OR type::text = %(type)s)) "
        "ORDER BY COALESCE(kodik_id = %(k)s, false) DESC, id LIMIT 1",
        {
            "k": str(kodik_id) if kodik_id else None,
            "s": str(shikimori_id) if shikimori_id else None,
            "t": rec.get("titleEn"),
            "type": rec.get("type"),
        },
    )
    return cur.fetchone()


def _plan(cur, rec: dict[str, Any], kind: str, column: str | None, s3, cfg: S3Config, *, refresh: bool, repair: bool) -> Job | str:
    """Решает по БД, нужно ли что-то скачивать. Возвращает Job или статус."""
    urls = poster_urls(rec) if kind == "poster" else screenshot_urls(rec)[:MAX_SCREENSHOTS_TRIED]
    if not urls:
        return "no_url"
    title_en = rec.get("titleEn")
    if not title_en or not rec.get("slug"):
        return "no_content"
    row = _find_content(cur, rec, column)
    if not row:
        print(f"  [SKIP] {title_en}: нет в БД")
        return "no_content"
    content_id, current, *rest = row
    # slug из БД уникален, slug из API — не всегда (иначе чужая картинка).
    slug = (rest[0] if rest else None) or rec["slug"]
    stem = slugify(slug) if kind == "poster" else f"{slugify(slug)}-backdrop"
    title_ru = rec.get("titleRu")
    alt = (title_ru or title_en) if kind == "poster" else f"Кадр: {title_ru or title_en}"
    alt = alt if len(alt) <= 255 else alt[:252] + "..."
    job = Job(kind, title_en, alt, content_id, stem, urls, column)
    has_status = "has_poster" if kind == "poster" else "has_backdrop"
    names = [f"{stem}.{ext}" for ext in EXTENSIONS]

    if current:
        if not (refresh or repair):
            return has_status
        cur.execute("SELECT filename FROM media WHERE id = %(id)s", {"id": current})
        media = cur.fetchone()
        if not media or media[0] not in names:
            return has_status  # картинку выбрал редактор — не трогаем
        job.media_id, job.filename, job.replace = current, media[0], True
        if not refresh:
            try:
                s3.head_object(Bucket=cfg.bucket, Key=_object_key(media[0]))
                return has_status  # файл на месте
            except ClientError as e:
                if e.response.get("Error", {}).get("Code") not in {"404", "NoSuchKey", "NotFound"}:
                    print(f"  [ERR] {title_en}: S3 — {e}")
                    return "error"
            except BotoCoreError as e:
                print(f"  [ERR] {title_en}: S3 — {e}")
                return "error"
        return job

    cur.execute("SELECT id, filename FROM media WHERE filename = ANY(%(f)s) ORDER BY id DESC LIMIT 1", {"f": names})
    found = cur.fetchone()
    if found:
        job.media_id = found[0]  # файл уже загружен — только привязываем
    return job


def _fetch(job: Job, s3, cfg: S3Config, *, timeout: int, retries: int, max_bytes: int) -> Result:
    """Скачивание и загрузка в S3. Без обращений к БД — можно в потоках."""
    if job.media_id is not None and not job.replace:
        return Result()
    errors: list[str] = []
    for url in job.urls:
        try:
            data, mime_type, width, height = download_image(url, retries=retries, timeout=timeout, max_bytes=max_bytes)
            break
        except Exception as e:  # noqa: BLE001
            errors.append(f"{url}: {e}")
    else:
        return Result(error="; ".join(errors), error_kind="download")

    ext = "jpg" if mime_type == "image/jpeg" else mime_type.split("/")[1]
    # при перезаливке ключ не меняется: на него уже ссылаются БД и сайт
    filename = job.filename or f"{job.stem}.{ext}"
    try:
        s3.put_object(Bucket=cfg.bucket, Key=_object_key(filename), Body=data, ContentType=mime_type)
    except (ClientError, BotoCoreError) as e:
        return Result(error=str(e), error_kind="s3")
    return Result(filename, mime_type, len(data), width, height)


def _save(cur, job: Job, res: Result, cfg: S3Config, media_cols: set[str], version_cols: set[str] | None, seo_support: SeoSupport | None) -> str:
    """Пишет результат в БД в своём SAVEPOINT."""
    if res.error:
        what = "скачивание" if res.error_kind == "download" else "S3"
        print(f"  [ERR] {job.title} ({job.kind}): {what} — {res.error}")
        return "error"

    cur.execute("SAVEPOINT sp_media")
    try:
        media_id = job.media_id
        if job.replace:
            values = {
                "mime_type": res.mime_type, "filesize": res.size,
                "width": res.width or None, "height": res.height or None,
            }
            sets = [f"{c} = %({c})s" for c in values if c in media_cols]
            if "updated_at" in media_cols:
                sets.append("updated_at = now()")
            if sets:
                cur.execute(f"UPDATE media SET {', '.join(sets)} WHERE id = %(id)s", {**values, "id": media_id})
            status = "updated"
        elif media_id is None:
            sql, params = build_media_insert(media_cols, {
                "filename": res.filename,
                "mime_type": res.mime_type,
                "filesize": res.size,
                "width": res.width or None,
                "height": res.height or None,
                "url": f"{cfg.public_url}/{_object_key(res.filename)}",
                "alt": job.alt,
            })
            cur.execute(sql, params)
            media_id = cur.fetchone()[0]
            status = "ok"
        else:
            status = "exists"

        if not job.replace and job.column:
            column = job.column
            # IS NULL — пока качали, картинку мог выбрать редактор.
            cur.execute(
                f"UPDATE content SET {column} = %(m)s, updated_at = now() "
                f"WHERE id = %(c)s AND {column} IS NULL",
                {"m": media_id, "c": job.content_id},
            )
            version_column = f"version_{column}"
            if version_cols is None or version_column in version_cols:
                cur.execute(
                    f"UPDATE _content_v SET {version_column} = COALESCE({version_column}, %(m)s) "
                    "WHERE parent_id = %(c)s",
                    {"m": media_id, "c": job.content_id},
                )
            # SEO: постер — картинка для превью по умолчанию.
            if job.kind == "poster" and seo_support is not None:
                set_seo_image(cur, job.content_id, media_id, seo_support)
        cur.execute("RELEASE SAVEPOINT sp_media")
    except Exception as e:  # noqa: BLE001
        cur.execute("ROLLBACK TO SAVEPOINT sp_media")
        cur.execute("RELEASE SAVEPOINT sp_media")
        print(f"  [ERR] {job.title} ({job.kind}): БД — {e}")
        return "error"
    print(f"  [{status.upper()}] {job.title} ({job.kind}): media.id={media_id}")
    return status


def _poster_column(poster_cols) -> str | None:
    if not poster_cols:
        return None
    return "poster_id" if "poster_id" in poster_cols else sorted(poster_cols)[0]


def process_record(cur, rec: dict[str, Any], s3, cfg: S3Config, media_cols: set[str], poster_cols: list[str], seo_support: SeoSupport | None = None, *, version_cols: set[str] | None = None, refresh: bool = False, repair: bool = False, timeout: int = 30, retries: int = 3, max_bytes: int = DEFAULT_MAX_BYTES) -> str:
    """Постер одной записи. Статусы: 'ok' | 'exists' | 'updated' | 'has_poster'
    | 'no_url' | 'no_content' | 'error'."""
    job = _plan(cur, rec, "poster", _poster_column(poster_cols), s3, cfg, refresh=refresh, repair=repair)
    if isinstance(job, str):
        return job
    res = _fetch(job, s3, cfg, timeout=timeout, retries=retries, max_bytes=max_bytes)
    return _save(cur, job, res, cfg, media_cols, version_cols, seo_support)


def process_backdrop(cur, rec: dict[str, Any], s3, cfg: S3Config, media_cols: set[str], *, version_cols: set[str] | None = None, refresh: bool = False, repair: bool = False, timeout: int = 30, retries: int = 3, max_bytes: int = DEFAULT_MAX_BYTES) -> str:
    """Скриншот -> content.backdrop. Выбранный редактором фон не перезаписывается."""
    job = _plan(cur, rec, "backdrop", "backdrop_id", s3, cfg, refresh=refresh, repair=repair)
    if isinstance(job, str):
        return job
    res = _fetch(job, s3, cfg, timeout=timeout, retries=retries, max_bytes=max_bytes)
    return _save(cur, job, res, cfg, media_cols, version_cols, None)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Загружает постеры в S3/MinIO и привязывает их к content")
    parser.add_argument("merged", help="JSON из Kodik API")
    parser.add_argument("--timeout", type=int, default=30, help="таймаут скачивания постера, секунд")
    parser.add_argument("--retries", type=int, default=3, help="количество повторов скачивания")
    parser.add_argument("--max-bytes", type=int, default=DEFAULT_MAX_BYTES, help="максимальный размер одного изображения")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help="параллельных скачиваний")
    parser.add_argument("--refresh", action="store_true", help="заново скачать картинки, загруженные пайплайном")
    parser.add_argument("--repair", action="store_true", help="перезалить те, чьих файлов нет в S3")
    args = parser.parse_args(argv)
    if not 1 <= args.workers <= 16:
        parser.error("--workers должен быть в диапазоне 1..16")
    if args.retries < 0 or args.timeout <= 0 or args.max_bytes <= 0:
        parser.error("--retries >= 0, --timeout и --max-bytes > 0")
    return args


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    records = load_json(args.merged)
    if not isinstance(records, list):
        raise SystemExit(f"Ошибка: {args.merged} должен содержать JSON-массив записей")
    records = [r for r in records if isinstance(r, dict)]

    cfg = S3Config.from_env()
    s3 = s3_client.build_client(cfg)
    print("\nПроверка подключения к S3...")
    try:
        s3.head_bucket(Bucket=cfg.bucket)
        print("OK: бакет доступен\n")
    except (ClientError, BotoCoreError) as e:
        raise SystemExit(f"ОШИБКА подключения к S3: {e}")

    counts: dict[str, dict[str, int]] = {"poster": {}, "backdrop": {}}
    failures = {"download": 0, "s3": 0, "db": 0}
    s3_in_row = 0
    changed = 0

    def count(kind: str, status: str) -> None:
        counts[kind][status] = counts[kind].get(status, 0) + 1

    with transaction(database_url()) as conn:
        with conn.cursor() as cur, ThreadPoolExecutor(max_workers=args.workers) as pool:
            cur.execute("SELECT pg_try_advisory_lock(hashtext('kodik-pipeline-posters'))")
            if not cur.fetchone()[0]:
                raise SystemExit("Загрузка постеров уже выполняется — запуск пропущен.")
            media_cols = table_columns(cur, "media")
            content_cols = table_columns(cur, "content")
            version_cols = table_columns(cur, "_content_v")
            seo_support = detect_seo_support(cur)
            columns = {
                "poster": _poster_column([c for c in content_cols if "poster" in c and c.endswith("_id")]),
                "backdrop": "backdrop_id" if "backdrop_id" in content_cols else None,
            }
            for kind, column in columns.items():
                if not column:
                    print(f"ВНИМАНИЕ: в content нет колонки для {kind} — пропускаю.")
            conn.commit()

            for start in range(0, len(records), BATCH_SIZE):
                jobs: list[Job] = []
                for rec in records[start:start + BATCH_SIZE]:
                    for kind, column in columns.items():
                        if not column:
                            continue
                        cur.execute("SAVEPOINT sp_plan")
                        try:
                            job = _plan(cur, rec, kind, column, s3, cfg, refresh=args.refresh, repair=args.repair)
                        except Exception as e:  # noqa: BLE001
                            cur.execute("ROLLBACK TO SAVEPOINT sp_plan")
                            print(f"  [ERR] {rec.get('titleEn')} ({kind}): {e}")
                            failures["db"] += 1
                            job = "error"
                        else:
                            cur.execute("RELEASE SAVEPOINT sp_plan")
                        if isinstance(job, str):
                            count(kind, job)
                        else:
                            jobs.append(job)
                conn.commit()  # не держим транзакцию открытой, пока идёт скачивание

                futures = {
                    pool.submit(
                        _fetch,
                        job,
                        s3,
                        cfg,
                        timeout=args.timeout,
                        retries=args.retries,
                        max_bytes=args.max_bytes,
                    ): job
                    for job in jobs
                }
                pending_commits = 0

                for future in as_completed(futures):
                    job = futures[future]
                    try:
                        res = future.result()
                    except Exception as e:  # noqa: BLE001
                        res = Result(error=str(e), error_kind="download")

                    status = _save(cur, job, res, cfg, media_cols, version_cols, seo_support)
                    count(job.kind, status)
                    if status == "error":
                        failures[res.error_kind or "db"] += 1
                    else:
                        changed += 1
                    s3_in_row = s3_in_row + 1 if res.error_kind == "s3" else 0
                    pending_commits += 1

                    if pending_commits >= COMMIT_EVERY:
                        conn.commit()
                        pending_commits = 0

                if pending_commits:
                    conn.commit()

                if s3_in_row >= MAX_S3_ERRORS_IN_ROW:
                    print("S3 отвечает ошибками подряд — останавливаюсь. Уже загруженное сохранено.")
                    break
                print(f"...обработано {min(start + BATCH_SIZE, len(records))} из {len(records)}")

    if changed:
        notify_frontend()

    for kind, label in (("poster", "Постеры"), ("backdrop", "Фоны")):
        c = counts[kind]
        print(
            f"{label}: новых={c.get('ok', 0)}, привязано={c.get('exists', 0)}, "
            f"обновлено={c.get('updated', 0)}, уже были={c.get('has_' + kind, 0)}, "
            f"без URL={c.get('no_url', 0)}, нет в БД={c.get('no_content', 0)}, ошибок={c.get('error', 0)}"
        )
    print(f"Ошибки: скачивание={failures['download']}, S3={failures['s3']}, БД={failures['db']}")
    # Отдельные битые ссылки не роняют задачу; проблемы S3/БД и полный провал — роняют.
    if failures["s3"] or failures["db"] or (failures["download"] and not changed):
        raise SystemExit("posters завершён с ошибками — см. лог выше.")


if __name__ == "__main__":
    main()
