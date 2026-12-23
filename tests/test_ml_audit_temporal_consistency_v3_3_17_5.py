import pandas as pd


def test_mixed_historical_timestamps_remain_parseable():
    samples = pd.Series([
        "2026-09-13T03:52:49.527051",
        "2026-09-13 04:34:20.200000",
        "2026-09-13T06:23:17.882600",
        "2026-09-13 06:58:10.347607",
    ])
    parsed = pd.to_datetime(samples, errors="coerce", format="mixed")
    assert parsed.notna().all()
    assert len(parsed) == 4
