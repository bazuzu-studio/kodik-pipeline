"""Итоги запуска команды — без БД, сети и форматирования.

Use case дописывает счётчики в current(); CLI (cli/runner.py) печатает таблицу и
пишет --report-json. Вне CLI (тесты) current() — отчёт «в никуда».
"""
from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

TOP_LIMIT = 10
_HTTP_RE = re.compile(r"(Kodik API|AniList)\D{0,20}?HTTP (\d{3})", re.IGNORECASE)


def error_type(exc: BaseException | str) -> str:
    """Ключ группировки: HTTP-статус внешнего API или имя класса исключения."""
    found = _HTTP_RE.search(str(exc))
    if found:
        return f"{found.group(1)} HTTP {found.group(2)}"
    return "Error" if isinstance(exc, str) else type(exc).__name__


@dataclass
class RunReport:
    command: str = ""
    dry_run: bool = False
    created: int = 0
    updated: int = 0
    skipped: int = 0
    locked: bool = False
    status: str = "ok"  # ok | errors | failed | locked
    exit_code: int = 0
    message: str = ""
    duration: float = 0.0
    started_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat(timespec="seconds"))
    metrics: dict[str, Any] = field(default_factory=dict)
    skips: Counter = field(default_factory=Counter)  # (тайтл, причина) -> вес
    errors: list[tuple[str, str, str]] = field(default_factory=list)  # (тип, где, текст)

    def skip(self, title: Any, reason: str, weight: int = 1) -> None:
        self.skipped += 1
        self.skips[(str(title or "—"), reason)] += max(1, weight)

    def error(self, exc: BaseException | str, title: Any = "") -> None:
        self.errors.append((error_type(exc), str(title or "—"), str(exc)[:500]))

    def metric(self, label: str, value: Any) -> None:
        self.metrics[label] = value

    def add(self, label: str, value: int = 1) -> None:
        self.metrics[label] = self.metrics.get(label, 0) + value

    def top_skips(self, limit: int = TOP_LIMIT) -> list[dict[str, Any]]:
        ranked = sorted(self.skips.items(), key=lambda kv: (-kv[1], kv[0]))[:limit]
        return [{"title": t, "reason": r, "weight": w} for (t, r), w in ranked]

    def error_groups(self) -> list[dict[str, Any]]:
        counts = Counter(kind for kind, _, _ in self.errors)
        groups = []
        for kind, count in counts.most_common():
            sample = next((f"{where}: {text}" for k, where, text in self.errors if k == kind), "")
            groups.append({"type": kind, "count": count, "sample": sample})
        return groups

    def to_dict(self) -> dict[str, Any]:
        return {
            "command": self.command, "status": self.status, "exit_code": self.exit_code,
            "dry_run": self.dry_run, "message": self.message,
            "started_at": self.started_at, "duration_seconds": round(self.duration, 2),
            "totals": {"created": self.created, "updated": self.updated,
                       "skipped": self.skipped, "errors": len(self.errors)},
            "metrics": self.metrics,
            "top_skips": self.top_skips(),
            "errors_by_type": self.error_groups(),
        }


_current = RunReport()


def current() -> RunReport:
    return _current


def start(command: str, *, dry_run: bool = False) -> RunReport:
    global _current
    _current = RunReport(command=command, dry_run=dry_run)
    return _current
