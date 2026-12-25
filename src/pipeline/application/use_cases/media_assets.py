"""Staged image pipeline: discover -> transfer -> register -> link.

The registry is deliberately independent from Payload's media collection and is
created lazily. It makes failed transfers retryable and records content hashes.
"""
from __future__ import annotations

import hashlib
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Any, Callable
from urllib.parse import urlparse

from botocore.exceptions import ClientError

from config.settings import S3Config, database_url
from pipeline.infrastructure.database.connection import table_columns, transaction
from pipeline.infrastructure.http.image_downloader import DEFAULT_MAX_BYTES, download_image
from pipeline.infrastructure.database.repositories.seo import detect_seo_support, set_seo_image
from pipeline.domain.report import current

REGISTRY = "pipeline_media_assets"


def ensure_registry(cur) -> None:
    cur.execute(f"""CREATE TABLE IF NOT EXISTS {REGISTRY} (
        id BIGSERIAL PRIMARY KEY,
        content_id BIGINT NOT NULL,
        kind TEXT NOT NULL CHECK (kind IN ('poster','backdrop')),
        source_url TEXT NOT NULL,
        object_key TEXT,
        filename TEXT,
        sha256 CHAR(64),
        mime_type TEXT,
        filesize BIGINT,
        width INTEGER,
        height INTEGER,
        media_id BIGINT,
        alt_text VARCHAR(255),
        status TEXT NOT NULL DEFAULT 'pending',
        attempts INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        UNIQUE(content_id, kind)
    )""")
    cur.execute(f"CREATE INDEX IF NOT EXISTS {REGISTRY}_status_idx ON {REGISTRY}(status, kind)")


def discover(cur, records: list[dict[str, Any]], *, refresh: bool = False) -> int:
    """Upsert desired source URLs; preserve completed assets unless refresh."""
    ensure_registry(cur)
    count = 0
    for rec in records:
        if not rec.get('titleEn') or not rec.get('slug'):
            continue
        if rec.get('kodikId'):
            cur.execute("SELECT id FROM content WHERE kodik_id=%s ORDER BY id LIMIT 1", (str(rec['kodikId']),))
        else:
            cur.execute("SELECT id FROM content WHERE title_en=%s ORDER BY id LIMIT 1", (rec['titleEn'],))
        row = cur.fetchone()
        if not row:
            continue
        content_id = row[0]
        items = [('poster', rec.get('posterUrl'))]
        shots = rec.get('screenshots') or []
        backdrop = next((u.strip() for u in shots if isinstance(u, str) and urlparse(u.strip()).scheme in ('http','https')), None) if isinstance(shots, list) else None
        items.append(('backdrop', backdrop))
        for kind, url in items:
            if not url:
                continue
            cur.execute(f"""INSERT INTO {REGISTRY}(content_id,kind,source_url,alt_text,status)
                VALUES (%s,%s,%s,%s,'pending') ON CONFLICT(content_id,kind) DO UPDATE SET
                source_url=EXCLUDED.source_url, alt_text=EXCLUDED.alt_text,
                status=CASE WHEN %s OR {REGISTRY}.source_url <> EXCLUDED.source_url THEN 'pending' ELSE {REGISTRY}.status END,
                last_error=CASE WHEN %s OR {REGISTRY}.source_url <> EXCLUDED.source_url THEN NULL ELSE {REGISTRY}.last_error END,
                updated_at=now()""", (content_id, kind, url, (rec.get('titleRu') or rec.get('titleEn') or kind)[:255], refresh, refresh))
            count += 1
    return count


@dataclass
class Downloaded:
    content_id: int
    kind: str
    source_url: str
    object_key: str
    filename: str
    sha256: str
    mime_type: str
    filesize: int
    width: int
    height: int


def _transfer(row, s3, cfg: S3Config, *, timeout: int, retries: int, max_bytes: int) -> Downloaded:
    content_id, kind, url = row
    data, mime, width, height = download_image(url, timeout=timeout, retries=retries, max_bytes=max_bytes)
    digest = hashlib.sha256(data).hexdigest()
    ext = 'jpg' if mime == 'image/jpeg' else mime.split('/', 1)[1]
    filename = f"asset-{digest}.{ext}"
    key = f"media/{filename}"
    # Content-addressed keys avoid slug collisions and make retries idempotent.
    try:
        s3.head_object(Bucket=cfg.bucket, Key=key)
    except ClientError as exc:
        code = str(exc.response.get('Error', {}).get('Code', ''))
        if code not in {'404', 'NoSuchKey', 'NotFound'}:
            raise
        s3.put_object(Bucket=cfg.bucket, Key=key, Body=data, ContentType=mime, Metadata={'sha256': digest})
    return Downloaded(content_id, kind, url, key, filename, digest, mime, len(data), width, height)


def transfer_pending(*, s3, cfg: S3Config, workers: int = 4, timeout: int = 30, retries: int = 4, max_bytes: int = DEFAULT_MAX_BYTES, retry_failed: bool = False, progress: Callable[[int, int, int, int, float, str], None] | None = None) -> tuple[int,int]:
    with transaction(database_url()) as conn:
        with conn.cursor() as cur:
            ensure_registry(cur)
            status_clause = "status IN ('pending','failed')" if retry_failed else "status='pending'"
            cur.execute(f"SELECT content_id,kind,source_url FROM {REGISTRY} WHERE {status_clause} ORDER BY id")
            rows = cur.fetchall()
    ok = failed = 0
    started = time.monotonic()
    total = len(rows)
    if progress:
        progress(0, total, 0, 0, 0.0, 'start')
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(_transfer, row, s3, cfg, timeout=timeout, retries=retries, max_bytes=max_bytes): row for row in rows}
        for future in as_completed(futures):
            content_id, kind, url = futures[future]
            try:
                item = future.result()
                with transaction(database_url()) as conn:
                    with conn.cursor() as cur:
                        cur.execute(f"""UPDATE {REGISTRY} SET object_key=%s,filename=%s,sha256=%s,mime_type=%s,
                            filesize=%s,width=%s,height=%s,status='uploaded',attempts=attempts+1,last_error=NULL,updated_at=now()
                            WHERE content_id=%s AND kind=%s""", (item.object_key,item.filename,item.sha256,item.mime_type,item.filesize,item.width,item.height,content_id,kind))
                ok += 1
                if progress:
                    done = ok + failed
                    progress(done, total, ok, failed, time.monotonic() - started, f'{kind} content_id={content_id}: OK')
            except Exception as exc:  # noqa: BLE001
                with transaction(database_url()) as conn:
                    with conn.cursor() as cur:
                        cur.execute(f"UPDATE {REGISTRY} SET status='failed',attempts=attempts+1,last_error=%s,updated_at=now() WHERE content_id=%s AND kind=%s", (str(exc)[:4000],content_id,kind))
                failed += 1
                current().error(exc, f'{kind} content_id={content_id}')
                if progress:
                    done = ok + failed
                    progress(done, total, ok, failed, time.monotonic() - started, f'{kind} content_id={content_id}: ERROR: {str(exc)[:180]}')
    return ok, failed


def register_uploaded() -> tuple[int,int]:
    """Create media rows separately from transfer; transactionally idempotent."""
    with transaction(database_url()) as conn:
        with conn.cursor() as cur:
            ensure_registry(cur)
            media_cols = table_columns(cur, 'media')
            cur.execute(f"SELECT id,content_id,kind,filename,object_key,mime_type,filesize,width,height,alt_text FROM {REGISTRY} WHERE status='uploaded' ORDER BY id")
            rows = cur.fetchall()
            created = skipped = 0
            for asset_id,cid,kind,filename,key,mime,size,width,height,alt_text in rows:
                cur.execute("SELECT id FROM media WHERE filename=%s LIMIT 1", (filename,))
                found = cur.fetchone()
                if found:
                    media_id = found[0]; skipped += 1
                else:
                    values = {'filename':filename,'mime_type':mime,'filesize':size,'width':width or None,'height':height or None,'url':f"{S3Config.from_env().public_url}/{key}",'alt':alt_text or kind.capitalize()}
                    values = {k:v for k,v in values.items() if k in media_cols}
                    cols = ','.join(values)
                    cur.execute(f"INSERT INTO media ({cols}) VALUES ({','.join(['%s']*len(values))}) RETURNING id", tuple(values.values()))
                    media_id = cur.fetchone()[0]; created += 1
                cur.execute(f"UPDATE {REGISTRY} SET media_id=%s,status='registered',updated_at=now() WHERE id=%s", (media_id,asset_id))
    return created, skipped


def link_registered() -> int:
    """Link media to content and latest versions; never overwrite editor backdrop."""
    with transaction(database_url()) as conn:
        with conn.cursor() as cur:
            ensure_registry(cur)
            seo_support = detect_seo_support(cur)
            cur.execute("SELECT column_name FROM information_schema.columns WHERE table_name='content' AND table_schema='public'")
            content_cols = {r[0] for r in cur.fetchall()}
            cur.execute("SELECT column_name FROM information_schema.columns WHERE table_name='_content_v' AND table_schema='public'")
            version_cols = {r[0] for r in cur.fetchall()}
            cur.execute(f"SELECT content_id,kind,media_id FROM {REGISTRY} WHERE status='registered' AND media_id IS NOT NULL")
            rows = cur.fetchall(); linked = 0
            for cid,kind,mid in rows:
                col = 'poster_id' if kind == 'poster' else 'backdrop_id'
                vcol = 'version_poster_id' if kind == 'poster' else 'version_backdrop_id'
                if col not in content_cols: continue
                if kind == 'backdrop':
                    cur.execute(f"UPDATE content SET {col}=%s,updated_at=now() WHERE id=%s AND {col} IS NULL", (mid,cid))
                    if vcol in version_cols:
                        cur.execute(f"UPDATE _content_v SET {vcol}=COALESCE({vcol},%s) WHERE parent_id=%s", (mid,cid))
                else:
                    cur.execute(f"UPDATE content SET {col}=%s,updated_at=now() WHERE id=%s", (mid,cid))
                    if vcol in version_cols:
                        cur.execute(f"UPDATE _content_v SET {vcol}=%s WHERE parent_id=%s", (mid,cid))
                if kind == 'poster' and seo_support is not None:
                    set_seo_image(cur, cid, mid, seo_support)
                cur.execute(f"UPDATE {REGISTRY} SET status='linked',updated_at=now() WHERE content_id=%s AND kind=%s", (cid,kind))
                linked += 1
    return linked


def audit() -> list[tuple]:
    with transaction(database_url()) as conn:
        with conn.cursor() as cur:
            ensure_registry(cur)
            cur.execute(f"SELECT status,kind,count(*) FROM {REGISTRY} GROUP BY status,kind ORDER BY status,kind")
            return cur.fetchall()
