"""Обработчики команд CLI."""
from __future__ import annotations


def sync_voiceovers_command(args) -> None:
    from pipeline.application.use_cases.sync_voiceovers import run
    run(args)


def match_voiceovers_command(args) -> None:
    from pipeline.application.use_cases.match_voiceovers import run
    run(args)


def sync_dubs_command(args) -> None:
    from pipeline.application.use_cases.sync_video_sources import run
    run(args)
