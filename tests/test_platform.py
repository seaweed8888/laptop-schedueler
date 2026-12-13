import sys

import pytest

from laptopscheduler import LaptopScheduler, preview_schedule


@pytest.mark.skipif(sys.platform == "win32", reason="requires an unsupported host")
def test_unsupported_host_does_not_create_state(tmp_path, monkeypatch):
    monkeypatch.delenv("LOCALAPPDATA", raising=False)
    directory = tmp_path / "unused"
    with pytest.raises(OSError, match="requires Windows"):
        LaptopScheduler("portable-test", database=directory / "ledger.sqlite3")
    assert not directory.exists()


def test_preview_has_no_platform_dependency():
    report = preview_schedule(
        "interval", {"seconds": 3}, start=0, until=6, catch_up="all"
    )
    assert [row["utc"] for row in report["occurrences"]] == [
        "1970-01-01T00:00:00Z",
        "1970-01-01T00:00:03Z",
        "1970-01-01T00:00:06Z",
    ]
