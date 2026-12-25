"""check на реальном Postgres (TEST_DATABASE_URL, схема tests/fixtures/schema.sql)."""
import json
import os

import psycopg2
import pytest

from pipeline.application.use_cases import check as checks
from pipeline.cli import app
from pipeline.infrastructure.database.connection import readonly
from pipeline.infrastructure.database.repositories.check import Db

URL = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not URL, reason="TEST_DATABASE_URL не задан")


@pytest.fixture()
def cur():
    conn = psycopg2.connect(URL)
    conn.autocommit = True
    c = conn.cursor()
    c.execute("TRUNCATE episodes, seasons, _content_v_rels, _content_v, content_rels, content, genres, media "
              "RESTART IDENTITY CASCADE")
    yield c
    conn.close()


def run(**kwargs):
    with readonly(URL) as conn:
        return checks.run_checks(Db(conn), **kwargs)


def codes(result):
    return {p.code: p.severity for p in result.problems}


def add_title(c, kodik="k1", **extra):
    c.execute("INSERT INTO content (type, title_en, title_ru, slug, kodik_id, shikimori_id) "
              "VALUES ('series', %s, %s, %s, %s, %s) RETURNING id", (kodik, kodik, extra.get("slug", kodik), kodik, "1"))
    return c.fetchone()[0]


def test_empty_db_has_no_errors(cur, tmp_path):
    result = run(state_path=str(tmp_path / "none.json"))
    assert result.totals()[0] == 0


def test_broken_links_and_duplicates_are_errors(cur):
    cid = add_title(cur, "a", slug="a")
    add_title(cur, "a", slug="a-2")
    cur.execute("UPDATE content SET poster_id = 999 WHERE id = %s", (cid,))
    cur.execute("INSERT INTO seasons (content_id, season_number) VALUES (%s, 1), (%s, 1)", (cid, cid))
    cur.execute("INSERT INTO episodes (season_id, episode_number) VALUES (NULL, 1)")
    found = codes(run(wanted=["health"]))
    for code in ("broken_poster_id", "duplicate_kodik_id", "duplicate_seasons", "orphan_episodes"):
        assert found[code] == "ERROR", code
    assert found["duplicate_shikimori_id"] == "WARNING"


def test_missing_optional_column_does_not_crash(cur, monkeypatch):
    monkeypatch.setenv("RELEASE_STATUS_COLUMN", "no_such_column")
    result = run(wanted=["content", "schedule"])
    assert "section_failed" not in codes(result)
    assert any("no_such_column" in note for note in result.sections["content"].notes)


def test_connection_is_read_only(cur):
    with readonly(URL) as conn, conn.cursor() as c, pytest.raises(psycopg2.errors.ReadOnlySqlTransaction):
        c.execute("DELETE FROM content")


def test_cli_json_exit_code_and_report(cur, monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("DATABASE_URL", URL)
    cur.execute("INSERT INTO episodes (season_id, episode_number) VALUES (NULL, 1)")
    report = tmp_path / "r.json"
    with pytest.raises(SystemExit) as exit_info:
        app.main(["check", "--json", "--section", "episodes", "--report-json", str(report)])
    assert exit_info.value.code == 1
    assert json.loads(capsys.readouterr().out)["verdict"] == "ERRORS"  # stdout — чистый JSON
    saved = json.loads(report.read_text())
    assert saved["exit_code"] == 1 and saved["totals"]["errors"] == 1


def test_mask_login():
    assert checks.mask_login("ivan.petrov@gmail.com") == "i***@g***.com"
    assert checks.mask_login("admin") == "a***"
