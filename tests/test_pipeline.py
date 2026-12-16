from datetime import datetime, timezone
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from api_extract import raw_object_key


def test_raw_object_key_is_partitioned_by_date():
    timestamp = datetime(2026, 2, 3, 12, 5, 6, tzinfo=timezone.utc)

    key = raw_object_key(timestamp)

    assert key == "raw/year=2026/month=02/day=03/20260203T120506Z.json"
