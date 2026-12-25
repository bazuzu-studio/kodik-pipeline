"""Общий вывод: логи и прогресс-бары на rich.

В терминале — цветные логи и живые прогресс-бары. Без TTY (Dokploy Schedules,
перенаправление в файл) — те же логи без ANSI, а прогресс — отдельной строкой раз
в несколько секунд.
"""
from __future__ import annotations

import logging
import sys
import time
from contextlib import contextmanager
from typing import Iterator

from rich.console import Console
from rich.logging import RichHandler
from rich.progress import (BarColumn, MofNCompleteColumn, Progress, ProgressColumn,
                           SpinnerColumn, TextColumn, TimeElapsedColumn, TimeRemainingColumn)
from rich.text import Text

LOG_EVERY = 10.0  # сек между строками прогресса без TTY
WIDTH_NO_TTY = 160



class _Plain(logging.Handler):
    """До setup() (прямой вызов use case, тесты) — как обычный print."""

    def emit(self, record: logging.LogRecord) -> None:
        print(record.getMessage(), file=sys.stdout)


log = logging.getLogger("pipeline")
log.addHandler(_Plain())
log.setLevel(logging.INFO)
_console: Console | None = None
_progress: Progress | None = None
_depth = 0


def console() -> Console:
    if _console is None:
        setup()
    return _console


def setup(*, stderr: bool = False) -> None:
    """Настраивает логгер pipeline. stderr=True — когда stdout занят чистым JSON."""
    global _console
    probe = Console(stderr=stderr)
    _console = probe if probe.is_terminal else Console(stderr=stderr, width=WIDTH_NO_TTY)
    handler = RichHandler(console=_console, show_path=False, markup=False, omit_repeated_times=False,
                          log_time_format="[%Y-%m-%d %H:%M:%S]")
    handler.setFormatter(logging.Formatter("%(message)s"))
    log.handlers[:] = [handler]
    log.setLevel(logging.INFO)


class _Rate(ProgressColumn):
    def render(self, task) -> Text:
        speed = task.finished_speed or task.speed
        return Text(f"{speed:.1f}/с" if speed else "—/с", style="progress.data.speed")


class Tracker:
    def __init__(self, label: str, total: int | None, progress: Progress | None):
        self.label, self.total, self.done = label, total, 0
        self._progress = progress
        self._started = self._logged = time.monotonic()
        self._task = progress.add_task(label, total=total) if progress else None

    def advance(self, n: int = 1) -> None:
        self.done += n
        if self._progress:
            self._progress.update(self._task, advance=n)
        elif time.monotonic() - self._logged >= LOG_EVERY:
            self._log()

    def set_total(self, total: int | None) -> None:
        self.total = total
        if self._progress and total is not None:
            self._progress.update(self._task, total=total)

    def _log(self) -> None:
        self._logged = time.monotonic()
        elapsed = self._logged - self._started
        rate = self.done / elapsed if elapsed > 0 else 0.0
        of = f"/{self.total}" if self.total else ""
        eta = f", ETA {int((self.total - self.done) / rate)} с" if self.total and rate else ""
        log.info("%s: %s%s (%.1f/с%s)", self.label, self.done, of, rate, eta)

    def close(self) -> None:
        if self._progress:
            self._progress.remove_task(self._task)
        if self.done:
            self._log()


@contextmanager
def progress(label: str, total: int | None = None) -> Iterator[Tracker]:
    """Прогресс по страницам/тайтлам. Вложенные вызовы делят один живой блок."""
    global _progress, _depth
    out = console()
    if _progress is None and out.is_terminal:
        _progress = Progress(
            SpinnerColumn(), TextColumn("{task.description}", markup=False), BarColumn(),
            MofNCompleteColumn(), _Rate(), TimeElapsedColumn(), TextColumn("ETA"), TimeRemainingColumn(),
            console=out, transient=True, redirect_stdout=False, redirect_stderr=False,
        )
        _progress.start()
    _depth += 1
    tracker = Tracker(label, total, _progress)
    try:
        yield tracker
    finally:
        tracker.close()
        _depth -= 1
        if _depth == 0 and _progress is not None:
            _progress.stop()
            _progress = None
