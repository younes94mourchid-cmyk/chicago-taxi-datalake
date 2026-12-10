import pytest

from taxi_pipeline.common.periods import month_bounds, month_range


def test_month_range_crosses_year():
    assert month_range("2022-11", "2023-02") == ["2022-11", "2022-12", "2023-01", "2023-02"]


def test_month_bounds_is_half_open():
    assert month_bounds("2023-12") == ("2023-12-01T00:00:00", "2024-01-01T00:00:00")


@pytest.mark.parametrize("bad", ["2023-13", "23-01", "2023/01", ""])
def test_invalid_month(bad):
    with pytest.raises(ValueError):
        month_range(bad, "2023-01")


def test_reversed_range():
    with pytest.raises(ValueError):
        month_range("2023-03", "2023-01")
