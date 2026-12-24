#!/usr/bin/env python3
"""Совместимый запуск `python pipeline.py <команда>` (задачи Dokploy не меняются)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
# src должен стоять раньше корня, иначе `import pipeline` найдёт этот файл, а не пакет.
sys.path[:0] = [str(ROOT / "src"), str(ROOT)]

from pipeline.cli.app import main  # noqa: E402

if __name__ == "__main__":
    main(sys.argv[1:])
