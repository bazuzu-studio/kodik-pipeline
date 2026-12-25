import json

import pytest

from pipeline.cli import app
from pipeline.domain import report as reports
from pipeline.infrastructure.database.connection import LockBusy


def test_every_command_accepts_report_json():
    for name, parser in app.build_parser()._subparsers._group_actions[0].choices.items():
        assert any("--report-json" in a.option_strings for a in parser._actions), name


def test_top_skips_and_error_groups():
    report = reports.start("x")
    report.skip("A", "r", 2)
    report.skip("B", "r", 9)
    report.error(RuntimeError("Kodik API HTTP 500"), "t")
    report.error(ValueError("bad"), "u")
    report.error(ValueError("bad2"), "v")
    assert [s["title"] for s in report.top_skips()] == ["B", "A"]
    assert [(g["type"], g["count"]) for g in report.error_groups()] == [("ValueError", 2), ("Kodik API HTTP 500", 1)]


@pytest.mark.parametrize("failure, status, code", [
    (LockBusy("занято"), "locked", "занято"),
    (SystemExit("сломалось"), "failed", "сломалось"),
])
def test_exit_is_preserved_and_reported(monkeypatch, tmp_path, failure, status, code):
    def boom(args):
        if isinstance(failure, LockBusy):
            reports.current().locked = True  # отчёт запуска создаётся в runner
        raise failure

    monkeypatch.setattr(app, "revalidate_command", boom)
    out = tmp_path / "r.json"
    with pytest.raises(SystemExit) as exit_info:
        app.main(["revalidate", "--report-json", str(out)])
    assert exit_info.value.code == code
    data = json.loads(out.read_text(encoding="utf-8"))
    assert data["status"] == status and data["exit_code"] == 1
