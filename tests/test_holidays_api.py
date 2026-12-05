from datetime import date

import pytest

from vuelos.bronze.holidays_api import holidays_url, validate_holidays, years_in_range
from vuelos.common.config import load_settings

NEW_YEAR = {"date": "2015-01-01", "localName": "New Year's Day", "name": "New Year's Day", "global": True}


def test_years_in_range():
    assert years_in_range(date(2015, 1, 1), date(2015, 12, 31)) == [2015]
    assert years_in_range(date(2014, 12, 1), date(2016, 1, 31)) == [2014, 2015, 2016]
    with pytest.raises(ValueError):
        years_in_range(date(2016, 1, 1), date(2015, 1, 1))


def test_holidays_url_from_settings_template():
    url = holidays_url(load_settings("dev").holidays_api_url, 2015)
    assert url == "https://date.nager.at/api/v3/PublicHolidays/2015/US"


def test_validate_ok():
    assert validate_holidays([NEW_YEAR], 2015) is None


@pytest.mark.parametrize("payload, fragment", [
    ({"error": "x"}, "no es una lista"),
    ([], "no devolvió"),
    (["x"], "no es un objeto"),
    ([{"date": "2015-01-01", "name": "x"}], "localName"),
    ([NEW_YEAR], "fuera de 2016"),
])
def test_validate_problems(payload, fragment):
    year = 2016 if fragment == "fuera de 2016" else 2015
    assert fragment in validate_holidays(payload, year)
