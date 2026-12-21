import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
settings = ROOT / ".env"
config = dict(line.split("=", 1) for line in settings.read_text(encoding="utf-8-sig").splitlines()
              if line.startswith("OLIST_DATA_DIR=")) if settings.exists() else {}
DATA = ROOT / os.getenv("OLIST_DATA_DIR", config.get("OLIST_DATA_DIR", "data"))
