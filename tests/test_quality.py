import pytest

from vuelos.common.quality import (
    ERROR,
    WARN,
    CheckResult,
    DataQualityError,
    blocking_failures,
    enforce,
    summarize,
)


def test_passes_with_zero_failures():
    assert CheckResult("t", "r", ERROR, 0, 100).passed


def test_tolerance():
    assert CheckResult("t", "r", ERROR, 1, 100, max_failed_ratio=0.01).passed
    assert not CheckResult("t", "r", ERROR, 2, 100, max_failed_ratio=0.01).passed


def test_empty_table_ratio():
    r = CheckResult("t", "r", ERROR, 0, 0)
    assert r.failed_ratio == 0 and r.passed


def test_invalid_severity():
    with pytest.raises(ValueError):
        CheckResult("t", "r", "fatal", 0, 1)


def test_only_errors_block():
    warn = CheckResult("t", "w", WARN, 5, 10)
    err_ok = CheckResult("t", "e1", ERROR, 0, 10)
    err_fail = CheckResult("t", "e2", ERROR, 1, 10)
    assert blocking_failures([warn, err_ok, err_fail]) == [err_fail]
    enforce([warn, err_ok])  # no lanza
    with pytest.raises(DataQualityError, match="e2"):
        enforce([warn, err_fail])


def test_summary_labels():
    text = summarize([CheckResult("t", "w", WARN, 5, 10), CheckResult("t", "e", ERROR, 0, 10)])
    assert "[WARN] t.w" in text and "[OK  ] t.e" in text
