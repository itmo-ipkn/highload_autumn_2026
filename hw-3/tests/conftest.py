import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for sub in ("hadoop", "hadoop/mapreduce", "hadoop/scripts", "redis/load"):
    sys.path.insert(0, str(ROOT / sub))
