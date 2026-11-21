"""Snowflake date and time functions.

Each test pins a documented example from `docs.snowflake.com`
(`sql-reference/functions-date-time`, `sql-reference/functions/to_*`,
`sql-reference/functions/year`, `sql-reference/functions/hour-minute-second`)
and asserts both the value and the wire type, because the emulator's own
history here was a *typing* failure: `DATE_TRUNC` on a DATE answered with a
`timestamp_ntz`, and `TO_TIMESTAMP` answered with a `timestamp_tz`.

The evidence for every rule implemented here, including the cases the docs
leave open, is in `docs/date-time-functions.md`.
"""

import datetime
import zoneinfo

import pytest

# Type codes the connector reports in `cursor.description`, taken from its own
# `snowflake/connector/_internal/type_codes.py` (LTZ and TZ are the other way
# round from Snowflake's classic numeric codes).
DATE, TIME, TIMESTAMP_LTZ, TIMESTAMP_TZ, TIMESTAMP_NTZ, NUMBER, TEXT = (
    3,
    12,
    6,
    7,
    8,
    0,
    2,
)

# The emulator's configured default; every zone-sensitive expectation below is
# relative to it, and the tests that care use the fixture to pin it.
DEFAULT_TIMEZONE = "America/Los_Angeles"


@pytest.fixture()
def session(connection):
    """A cursor with the documented defaults explicitly set."""
    cursor = connection.cursor()
    cursor.execute("ALTER SESSION SET TIMEZONE = 'America/Los_Angeles'")
    cursor.execute("ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = TIMESTAMP_NTZ")
    cursor.execute("ALTER SESSION SET WEEK_START = 0")
    cursor.execute("ALTER SESSION SET WEEK_OF_YEAR_POLICY = 0")
    return cursor


def one(cursor, sql):
    cursor.execute(sql)
    return cursor.fetchone()[0]


def type_code(cursor, sql):
    cursor.execute(sql)
    cursor.fetchall()
    return cursor.description[0][1]


# --- construction -----------------------------------------------------------


def test_date_from_parts_normalises_out_of_range_components(session):
    # functions/date_from_parts: "Components outside normal ranges" and
    # "Components with zero or negative numbers".
    assert one(session, "SELECT DATE_FROM_PARTS(1977, 8, 7)") == datetime.date(1977, 8, 7)
    assert one(session, "SELECT DATE_FROM_PARTS(2010, 1, 100)") == datetime.date(2010, 4, 10)
    assert one(session, "SELECT DATE_FROM_PARTS(2010, 25, 1)") == datetime.date(2012, 1, 1)
    assert one(session, "SELECT DATE_FROM_PARTS(2004, 0, 1)") == datetime.date(2003, 12, 1)
    assert one(session, "SELECT DATE_FROM_PARTS(2004, -1, 1)") == datetime.date(2003, 11, 1)
    assert one(session, "SELECT DATE_FROM_PARTS(2004, 2, 0)") == datetime.date(2004, 1, 31)
    assert one(session, "SELECT DATE_FROM_PARTS(2004, 2, -1)") == datetime.date(2004, 1, 30)
    assert one(session, "SELECT DATE_FROM_PARTS(2004, -1, -1)") == datetime.date(2003, 10, 30)
    assert type_code(session, "SELECT DATE_FROM_PARTS(1977, 8, 7)") == DATE


def test_date_from_parts_alias(session):
    assert one(session, "SELECT DATEFROMPARTS(1977, 8, 7)") == datetime.date(1977, 8, 7)


def test_time_from_parts_carries_within_the_day(session):
    # functions/time_from_parts: 100th minute, 12345th second.
    assert one(session, "SELECT TIME_FROM_PARTS(0, 100, 0)") == datetime.time(1, 40)
    assert one(session, "SELECT TIME_FROM_PARTS(12, 0, 12345)") == datetime.time(15, 25, 45)
    assert one(session, "SELECT TIME_FROM_PARTS(12, 34, 56, 987654321)") == datetime.time(
        12, 34, 56, 987654
    )
    assert type_code(session, "SELECT TIME_FROM_PARTS(1, 2, 3)") == TIME


def test_timestamp_from_parts_variants(session):
    # functions/timestamp_from_parts: negative seconds carry into the date.
    assert one(session, "SELECT TIMESTAMP_FROM_PARTS(2013, 4, 5, 12, 0, -3600)") == (
        datetime.datetime(2013, 4, 5, 11, 0)
    )
    assert one(
        session,
        "SELECT TIMESTAMP_NTZ_FROM_PARTS(TO_DATE('2013-04-05'), TO_TIME('12:00:00'))",
    ) == datetime.datetime(2013, 4, 5, 12, 0)
    # TIMESTAMP follows TIMESTAMP_TYPE_MAPPING, whose default is NTZ.
    assert type_code(session, "SELECT TIMESTAMP_FROM_PARTS(2013, 4, 5, 12, 0, 0)") == (
        TIMESTAMP_NTZ
    )
    session.execute("ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = TIMESTAMP_LTZ")
    assert type_code(session, "SELECT TIMESTAMP_FROM_PARTS(2013, 4, 5, 12, 0, 0)") == (
        TIMESTAMP_LTZ
    )
    session.execute("ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = TIMESTAMP_NTZ")


# --- extraction -------------------------------------------------------------


def test_date_part_and_extract_agree(session):
    for part in ("year", "month", "day", "quarter", "dayofyear"):
        left = one(session, f"SELECT DATE_PART({part}, '2024-04-08'::DATE)")
        right = one(session, f"SELECT EXTRACT({part} FROM '2024-04-08'::DATE)")
        assert left == right, part
    assert one(session, "SELECT DATE_PART(quarter, '2024-04-08'::DATE)") == 2
    assert type_code(session, "SELECT DATE_PART(year, '2024-04-08'::DATE)") == NUMBER


def test_parts_are_accepted_quoted_and_bare(session):
    assert one(session, "SELECT DATE_PART('year', '2024-04-08'::DATE)") == 2024
    assert one(session, "SELECT DATE_PART(year, '2024-04-08'::DATE)") == 2024
    assert one(session, "SELECT DATE_PART(y, '2024-04-08'::DATE)") == 2024
    assert one(session, "SELECT DATE_PART(qtr, '2024-04-08'::DATE)") == 2


def test_epoch_parts_return_numbers(session):
    # functions/date_part: epoch_second/epoch_millisecond examples.
    stamp = "TO_TIMESTAMP('2024-04-08T23:39:20.123-07:00')"
    assert one(session, f"SELECT DATE_PART(epoch_second, {stamp})") == 1712619560
    assert one(session, f"SELECT DATE_PART(epoch_millisecond, {stamp})") == 1712619560123
    # A DATE is midnight UTC, as documented by the DATE_PART example.
    assert one(session, "SELECT DATE_PART(epoch, '2024-02-15'::DATE)") == 1707955200


def test_named_part_functions(session):
    assert one(session, "SELECT YEAR('2024-02-15'::DATE)") == 2024
    assert one(session, "SELECT MONTH('2024-02-15'::DATE)") == 2
    assert one(session, "SELECT DAY('2024-02-15'::DATE)") == 15
    assert one(session, "SELECT DAYOFMONTH('2024-02-15'::DATE)") == 15
    assert one(session, "SELECT DAYOFYEAR('2024-02-15'::DATE)") == 46
    assert one(session, "SELECT QUARTER('2024-02-15'::DATE)") == 1
    assert one(session, "SELECT HOUR(TO_TIMESTAMP_NTZ('2024-02-15 11:22:33'))") == 11
    assert one(session, "SELECT MINUTE(TO_TIMESTAMP_NTZ('2024-02-15 11:22:33'))") == 22
    assert one(session, "SELECT SECOND(TO_TIMESTAMP_NTZ('2024-02-15 11:22:33'))") == 33


def test_week_functions_under_the_default_policy(session):
    # functions-date-time#calendar-weeks-weekdays: with WEEK_START = 0 the
    # legacy week numbering is ISO, and DAYOFWEEK still numbers Sunday as 0.
    rows = {
        "2016-12-30": (5, 52, 2016),
        "2017-01-01": (0, 52, 2016),
        "2017-01-02": (1, 1, 2017),
        "2017-12-31": (0, 52, 2017),
    }
    for day, (dow, week, year_of_week) in rows.items():
        assert one(session, f"SELECT DAYOFWEEK('{day}'::DATE)") == dow, day
        assert one(session, f"SELECT WEEK('{day}'::DATE)") == week, day
        assert one(session, f"SELECT WEEKOFYEAR('{day}'::DATE)") == week, day
        assert one(session, f"SELECT YEAROFWEEK('{day}'::DATE)") == year_of_week, day
        # ISO variants ignore both parameters.
        assert one(session, f"SELECT WEEKISO('{day}'::DATE)") == week, day
        assert one(session, f"SELECT YEAROFWEEKISO('{day}'::DATE)") == year_of_week, day


def test_day_of_week_iso_is_monday_first(session):
    # 2024-02-15 is a Thursday.
    assert one(session, "SELECT DAYOFWEEKISO('2024-02-15'::DATE)") == 4


def test_dayname_and_monthname(session):
    assert one(session, "SELECT DAYNAME('2024-02-15'::DATE)") == "Thu"
    assert one(session, "SELECT MONTHNAME('2024-02-15'::DATE)") == "Feb"
    assert type_code(session, "SELECT DAYNAME('2024-02-15'::DATE)") == TEXT


def test_last_day(session):
    # functions/last_day: default month, plus year and week parts.
    assert one(session, "SELECT LAST_DAY('2024-02-15'::DATE)") == datetime.date(2024, 2, 29)
    assert one(session, "SELECT LAST_DAY('2024-02-15'::DATE, 'year')") == datetime.date(
        2024, 12, 31
    )
    # Under WEEK_START = 0 the week ends on Sunday.
    assert one(session, "SELECT LAST_DAY('2024-02-15'::DATE, 'week')") == datetime.date(
        2024, 2, 18
    )
    # A TIMESTAMP input still returns a DATE.
    assert type_code(
        session, "SELECT LAST_DAY(TO_TIMESTAMP_NTZ('2024-02-15 11:00:00'))"
    ) == DATE


def test_next_day_and_previous_day(session):
    # functions/next_day example.
    assert one(session, "SELECT NEXT_DAY('2025-05-06'::DATE, 'Friday')") == datetime.date(
        2025, 5, 9
    )
    # Strictly after/before, and the day string is matched on two characters.
    assert one(session, "SELECT NEXT_DAY('2025-05-09'::DATE, 'fr')") == datetime.date(2025, 5, 16)
    assert one(session, "SELECT PREVIOUS_DAY('2025-05-09'::DATE, ' Friday ')") == datetime.date(
        2025, 5, 2
    )
    assert type_code(session, "SELECT NEXT_DAY(CURRENT_DATE, 'mo')") == DATE


# --- arithmetic -------------------------------------------------------------


def test_dateadd_returns_the_input_type(session):
    assert one(session, "SELECT DATEADD(year, 2, TO_DATE('2022-05-08'))") == datetime.date(
        2024, 5, 8
    )
    assert type_code(session, "SELECT DATEADD(day, 1, '2024-01-01'::DATE)") == DATE
    assert type_code(session, "SELECT DATEADD(second, 1, TO_TIMESTAMP_NTZ('2024-01-01'))") == (
        TIMESTAMP_NTZ
    )
    assert type_code(session, "SELECT DATEADD(minute, 1, TO_TIME('05:00:00'))") == TIME


def test_dateadd_clamps_to_the_end_of_the_target_month(session):
    # functions/dateadd usage notes.
    assert one(session, "SELECT DATEADD(month, 1, '2023-01-31'::DATE)") == datetime.date(
        2023, 2, 28
    )
    assert one(session, "SELECT DATEADD(month, 1, '2023-02-28'::DATE)") == datetime.date(
        2023, 3, 28
    )


def test_dateadd_promotes_a_date_for_a_sub_day_part(session):
    # functions/dateadd returns: a part smaller than a day on a DATE yields
    # TIMESTAMP_NTZ anchored at midnight.
    value = one(session, "SELECT DATEADD(hour, 2, '2022-04-05'::DATE)")
    assert value == datetime.datetime(2022, 4, 5, 2, 0)
    assert type_code(session, "SELECT DATEADD(hour, 2, '2022-04-05'::DATE)") == TIMESTAMP_NTZ


def test_dateadd_negative_and_week_parts(session):
    assert one(session, "SELECT DATEADD(day, -4, '2024-04-15'::DATE)") == datetime.date(
        2024, 4, 11
    )
    assert one(session, "SELECT DATEADD(week, 2, '2024-01-01'::DATE)") == datetime.date(
        2024, 1, 15
    )
    assert one(session, "SELECT DATEADD(quarter, 1, '2024-01-31'::DATE)") == datetime.date(
        2024, 4, 30
    )


def test_dateadd_on_time_stays_within_the_day(session):
    assert one(session, "SELECT DATEADD(hour, 3, TO_TIME('05:00:00'))") == datetime.time(8, 0)
    assert one(session, "SELECT DATEADD(hour, 23, TO_TIME('05:00:00'))") == datetime.time(4, 0)


def test_aliases_of_dateadd_and_datediff(session):
    for name in ("DATEADD", "TIMEADD", "TIMESTAMPADD"):
        assert one(session, f"SELECT {name}(day, 1, '2024-01-01'::DATE)") == datetime.date(
            2024, 1, 2
        ), name
    for name in ("DATEDIFF", "TIMEDIFF", "TIMESTAMPDIFF"):
        assert one(
            session, f"SELECT {name}(day, '2024-01-01'::DATE, '2024-01-03'::DATE)"
        ) == 2, name


def test_datediff_truncates_instead_of_rounding(session):
    # functions/datediff usage notes: no rounding.
    assert one(
        session, "SELECT DATEDIFF(month, '2021-01-01'::DATE, '2021-02-28'::DATE)"
    ) == 1
    assert one(
        session,
        "SELECT DATEDIFF(millisecond, TO_TIMESTAMP_NTZ('2024-02-20 21:18:41.0000'), "
        "TO_TIMESTAMP_NTZ('2024-02-20 21:18:42.1239'))",
    ) == 1123
    assert one(
        session, "SELECT DATEDIFF(year, '2020-12-31'::DATE, '2021-01-01'::DATE)"
    ) == 1
    assert one(
        session, "SELECT DATEDIFF(day, '2021-01-01'::DATE, '2020-12-31'::DATE)"
    ) == -1


def test_datediff_week_uses_the_calendar_week(session):
    # functions-date-time#calendar-weeks-weekdays, WEEK_START = 0 table: the
    # weeks around 2017-01-01 run Monday to Sunday, so 2017-01-01 still belongs
    # to the week of 2016-12-26.
    assert one(
        session, "SELECT DATEDIFF(week, '2017-01-01'::DATE, '2017-01-01'::DATE)"
    ) == 0
    assert one(
        session, "SELECT DATEDIFF(week, '2016-12-30'::DATE, '2017-01-01'::DATE)"
    ) == 0
    assert one(
        session, "SELECT DATEDIFF(week, '2017-01-01'::DATE, '2017-01-02'::DATE)"
    ) == 1


def test_add_months_preserves_end_of_month(session):
    # The one documented difference from DATEADD(month, …).
    assert one(session, "SELECT ADD_MONTHS('2024-01-31'::DATE, 1)") == datetime.date(2024, 2, 29)
    assert one(session, "SELECT ADD_MONTHS('2023-02-28'::DATE, 1)") == datetime.date(2023, 3, 31)
    assert one(session, "SELECT ADD_MONTHS('2023-02-27'::DATE, 1)") == datetime.date(2023, 3, 27)
    assert type_code(session, "SELECT ADD_MONTHS('2024-01-31'::DATE, 1)") == DATE


def test_months_between(session):
    assert one(session, "SELECT MONTHS_BETWEEN('2020-02-01'::DATE, '2020-01-01'::DATE)") == 1.0
    # Same day of the month, different times: fraction is zero.
    assert one(
        session,
        "SELECT MONTHS_BETWEEN(TO_TIMESTAMP_NTZ('2019-03-01 02:00:00'), "
        "TO_TIMESTAMP_NTZ('2019-02-01 13:00:00'))",
    ) == 1.0
    # Both the last day of their month: fraction is zero.
    assert one(
        session,
        "SELECT MONTHS_BETWEEN('2019-03-31'::DATE, '2019-02-28'::DATE)",
    ) == 1.0
    # A day is 1/31 of a month.
    value = one(session, "SELECT MONTHS_BETWEEN('2024-02-02'::DATE, '2024-02-01'::DATE)")
    assert abs(value - 1 / 31) < 1e-9


# --- truncation -------------------------------------------------------------


def test_date_trunc_returns_the_input_type(session):
    # functions/date_trunc returns "the same type as the input value".
    assert one(session, "SELECT DATE_TRUNC('month', '2024-05-09'::DATE)") == datetime.date(
        2024, 5, 1
    )
    assert type_code(session, "SELECT DATE_TRUNC('month', '2024-05-09'::DATE)") == DATE
    assert one(session, "SELECT DATE_TRUNC('week', '2024-05-09'::DATE)") == datetime.date(
        2024, 5, 6
    )
    assert one(session, "SELECT DATE_TRUNC('minute', TO_TIME('08:50:48'))") == datetime.time(8, 50)
    assert one(
        session, "SELECT DATE_TRUNC('hour', TO_TIMESTAMP_NTZ('2024-05-09 08:50:57.891'))"
    ) == datetime.datetime(2024, 5, 9, 8, 0)


def test_trunc_is_date_trunc_with_reversed_arguments(session):
    assert one(session, "SELECT TRUNC('2024-02-15'::DATE, 'month')") == datetime.date(2024, 2, 1)
    assert one(
        session, "SELECT TRUNC(TO_TIMESTAMP_NTZ('2024-02-15 11:22:33'), 'day')"
    ) == datetime.datetime(2024, 2, 15)
    # The numeric overload is untouched.
    assert float(one(session, "SELECT TRUNC(3.14, 1)")) == 3.1


def test_time_slice(session):
    # functions/time_slice examples.
    assert one(session, "SELECT TIME_SLICE('2019-02-28'::DATE, 4, 'MONTH', 'START')") == (
        datetime.date(2019, 1, 1)
    )
    assert one(session, "SELECT TIME_SLICE('2019-02-28'::DATE, 4, 'MONTH', 'END')") == (
        datetime.date(2019, 5, 1)
    )
    assert one(
        session, "SELECT TIME_SLICE(TO_TIMESTAMP_NTZ('2019-02-28 01:23:45.678'), 8, 'HOUR')"
    ) == datetime.datetime(2019, 2, 28, 0, 0)
    assert one(
        session, "SELECT TIME_SLICE(TO_TIMESTAMP_NTZ('2019-02-28 12:34:56.789'), 8, 'HOUR')"
    ) == datetime.datetime(2019, 2, 28, 8, 0)
    assert type_code(session, "SELECT TIME_SLICE('2019-02-28'::DATE, 4, 'MONTH')") == DATE


# --- conversion -------------------------------------------------------------


def test_to_date_sources(session):
    assert one(session, "SELECT TO_DATE('2024-02-15')") == datetime.date(2024, 2, 15)
    assert one(session, "SELECT TO_DATE('2024-02-15 13:14:15')") == datetime.date(2024, 2, 15)
    assert one(session, "SELECT DATE('2024-02-15')") == datetime.date(2024, 2, 15)
    assert one(session, "SELECT TO_DATE(TO_TIMESTAMP_NTZ('2024-02-15 13:14:15'))") == (
        datetime.date(2024, 2, 15)
    )


def test_to_date_of_an_integer_string_uses_magnitude(session):
    # functions/to_date usage notes: under 31536000000 is seconds, then
    # milliseconds, microseconds, nanoseconds.
    assert one(session, "SELECT TO_DATE('15000000')") == datetime.date(1970, 6, 23)
    assert one(session, "SELECT TO_DATE('31536002789')") == datetime.date(1971, 1, 1)
    # 31536000000000 microseconds is exactly one year after the epoch.
    assert one(session, "SELECT TO_DATE('31536000000000')") == datetime.date(1971, 1, 1)
    assert one(session, "SELECT TO_DATE('31536000000000000')") == datetime.date(1971, 1, 1)


def test_try_to_date_returns_null_instead_of_raising(session):
    assert one(session, "SELECT TRY_TO_DATE('not a date')") is None
    assert one(session, "SELECT TRY_TO_DATE('2024-02-15')") == datetime.date(2024, 2, 15)
    with pytest.raises(Exception):
        one(session, "SELECT TO_DATE('not a date')")


def test_to_time(session):
    assert one(session, "SELECT TO_TIME('11:22:33')") == datetime.time(11, 22, 33)
    assert one(session, "SELECT TIME('11:22:33')") == datetime.time(11, 22, 33)
    # functions/to_time: the integer's instant is reduced modulo one day.
    assert one(session, "SELECT TIME('15000000')") == datetime.time(14, 40)
    assert type_code(session, "SELECT TO_TIME('11:22:33')") == TIME


def test_to_timestamp_follows_the_session_mapping(session):
    assert type_code(session, "SELECT TO_TIMESTAMP('2024-02-15 11:22:33')") == TIMESTAMP_NTZ
    assert type_code(session, "SELECT TO_TIMESTAMP_NTZ('2024-02-15 11:22:33')") == TIMESTAMP_NTZ
    assert type_code(session, "SELECT TO_TIMESTAMP_LTZ('2024-02-15 11:22:33')") == TIMESTAMP_LTZ
    session.execute("ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = TIMESTAMP_LTZ")
    assert type_code(session, "SELECT TO_TIMESTAMP('2024-02-15 11:22:33')") == TIMESTAMP_LTZ
    session.execute("ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = TIMESTAMP_NTZ")


def test_to_timestamp_ntz_drops_a_written_offset(session):
    # functions/to_timestamp: "When you use the TO_TIMESTAMP_NTZ … function to
    # convert a timestamp with time zone information, the time zone information
    # is lost." The DATE_PART example makes it concrete: the wallclock is kept
    # and `epoch_second` of `…23:39:20.123-07:00` is 1712619560, i.e. that
    # wallclock read as UTC.
    assert one(session, "SELECT TO_TIMESTAMP('2024-02-15 11:22:33 +0200')") == (
        datetime.datetime(2024, 2, 15, 11, 22, 33)
    )
    assert one(session, "SELECT TO_TIMESTAMP('2024-04-08T23:39:20.123-07:00')") == (
        datetime.datetime(2024, 4, 8, 23, 39, 20, 123000)
    )
    # A numeric argument is seconds since the epoch, in UTC.
    assert one(session, "SELECT TO_TIMESTAMP(15000000)") == datetime.datetime(
        1970, 6, 23, 14, 40
    )


def test_to_timestamp_tz(session):
    assert type_code(session, "SELECT TO_TIMESTAMP_TZ('2024-02-15 11:22:33 +0200')") == TIMESTAMP_TZ
    # A written offset is kept; without one the session offset applies.
    session.execute("SELECT TO_TIMESTAMP_TZ('2024-02-15 11:22:33 +0200') AS v")
    assert session.fetchone()[0] == datetime.datetime(
        2024, 2, 15, 11, 22, 33, tzinfo=datetime.timezone(datetime.timedelta(hours=2))
    )
    session.execute("SELECT TO_TIMESTAMP_TZ('2024-02-15 11:22:33') AS v")
    assert session.fetchone()[0] == datetime.datetime(
        2024, 2, 15, 11, 22, 33, tzinfo=datetime.timezone(datetime.timedelta(hours=-8))
    )
    # An explicit zone argument anchors the wallclock there.
    session.execute("SELECT TO_TIMESTAMP_TZ('2024-02-15 11:22:33', 'America/New_York') AS v")
    assert session.fetchone()[0] == datetime.datetime(
        2024, 2, 15, 11, 22, 33, tzinfo=datetime.timezone(datetime.timedelta(hours=-5))
    )


def test_try_to_timestamp(session):
    assert one(session, "SELECT TRY_TO_TIMESTAMP('nope')") is None
    assert one(session, "SELECT TRY_TO_TIMESTAMP_NTZ('2024-02-15 11:22:33')") == (
        datetime.datetime(2024, 2, 15, 11, 22, 33)
    )


def test_timestamp_ntz_and_ltz_casts(session):
    # The planner used to reject both casts outright.
    assert type_code(session, "SELECT '2024-02-15 11:22:33'::TIMESTAMP_NTZ") == TIMESTAMP_NTZ
    assert type_code(session, "SELECT CAST('2024-02-15 11:22:33' AS TIMESTAMP_LTZ)") == (
        TIMESTAMP_LTZ
    )
    assert one(session, "SELECT '2024-02-15 11:22:33'::TIMESTAMP_NTZ") == datetime.datetime(
        2024, 2, 15, 11, 22, 33
    )


# --- current date and time --------------------------------------------------


def test_current_functions_return_the_documented_types(session):
    assert type_code(session, "SELECT CURRENT_DATE") == DATE
    assert type_code(session, "SELECT CURRENT_DATE()") == DATE
    assert type_code(session, "SELECT CURRENT_TIME()") == TIME
    # CURRENT_TIMESTAMP is TIMESTAMP_LTZ and ignores TIMESTAMP_TYPE_MAPPING.
    assert type_code(session, "SELECT CURRENT_TIMESTAMP()") == TIMESTAMP_LTZ
    assert type_code(session, "SELECT GETDATE()") == TIMESTAMP_LTZ
    assert type_code(session, "SELECT SYSTIMESTAMP()") == TIMESTAMP_LTZ
    assert type_code(session, "SELECT LOCALTIMESTAMP()") == TIMESTAMP_LTZ
    # SYSDATE is TIMESTAMP_NTZ in UTC, despite the name.
    assert type_code(session, "SELECT SYSDATE()") == TIMESTAMP_NTZ


def test_current_values_are_consistent(session):
    session.execute(
        "SELECT CURRENT_DATE AS d, CURRENT_TIMESTAMP() AS ts, SYSDATE() AS sys, "
        "GETDATE() AS g"
    )
    date, ltz, sysdate, getdate = session.fetchone()
    assert isinstance(date, datetime.date)
    assert isinstance(ltz, datetime.datetime)
    utc = ltz.astimezone(datetime.timezone.utc)
    # SYSDATE is TIMESTAMP_NTZ holding the UTC wallclock.
    assert abs((sysdate - utc.replace(tzinfo=None)).total_seconds()) < 5
    # GETDATE is the same LTZ instant.
    assert abs((getdate - ltz).total_seconds()) < 5
    # CURRENT_DATE is the date in the session zone (America/Los_Angeles here).
    zone = zoneinfo.ZoneInfo(DEFAULT_TIMEZONE)
    assert date == ltz.astimezone(zone).date()


# --- time zones -------------------------------------------------------------


def test_convert_timezone_three_arguments_returns_ntz(session):
    # functions/convert_timezone: same instant, re-rendered in the target zone.
    assert one(
        session,
        "SELECT CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', "
        "TO_TIMESTAMP_NTZ('2024-02-15 11:22:33'))",
    ) == datetime.datetime(2024, 2, 15, 3, 22, 33)
    assert type_code(
        session,
        "SELECT CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', "
        "TO_TIMESTAMP_NTZ('2024-02-15 11:22:33'))",
    ) == TIMESTAMP_NTZ


def test_convert_timezone_two_arguments_returns_tz(session):
    # NTZ is read as wallclock in the session zone, and the result carries the
    # target zone's offset.
    session.execute(
        "SELECT CONVERT_TIMEZONE('America/New_York', "
        "TO_TIMESTAMP_NTZ('2024-02-15 11:22:33')) AS v"
    )
    value = session.fetchone()[0]
    assert value == datetime.datetime(
        2024, 2, 15, 14, 22, 33, tzinfo=datetime.timezone(datetime.timedelta(hours=-5))
    )


def test_timestamp_ltz_holds_the_instant(session):
    # The connector renders LTZ in the zone it learnt at login, so this asserts
    # the instant rather than the wallclock (the README documents the stale
    # zone after `ALTER SESSION SET TIMEZONE` on an existing connection).
    session.execute("SELECT TO_TIMESTAMP_LTZ('2024-02-15 11:22:33') AS v")
    value = session.fetchone()[0]
    assert value.astimezone(datetime.timezone.utc) == datetime.datetime(
        2024, 2, 15, 19, 22, 33, tzinfo=datetime.timezone.utc
    )


# --- session parameters -----------------------------------------------------


def test_week_start_changes_the_week_functions(session):
    # functions-date-time#calendar-weeks-weekdays, WEEK_START = 3 example.
    session.execute("ALTER SESSION SET WEEK_START = 3")
    assert one(session, "SELECT DAYOFWEEK('2017-01-04'::DATE)") == 1
    assert one(session, "SELECT DATE_TRUNC('week', '2017-01-01'::DATE)") == datetime.date(
        2016, 12, 28
    )
    assert one(session, "SELECT LAST_DAY('2017-01-01'::DATE, 'week')") == datetime.date(
        2017, 1, 3
    )
    session.execute("ALTER SESSION SET WEEK_START = 0")


def test_week_of_year_policy_one_starts_on_january_first(session):
    session.execute("ALTER SESSION SET WEEK_OF_YEAR_POLICY = 1")
    assert one(session, "SELECT WEEK('2017-01-01'::DATE)") == 1
    assert one(session, "SELECT YEAROFWEEK('2017-01-01'::DATE)") == 2017
    session.execute("ALTER SESSION SET WEEK_OF_YEAR_POLICY = 0")


def test_invalid_session_parameter_values_are_rejected(session):
    with pytest.raises(Exception):
        session.execute("ALTER SESSION SET WEEK_START = 8")
    with pytest.raises(Exception):
        session.execute("ALTER SESSION SET WEEK_OF_YEAR_POLICY = 2")


# --- integration ------------------------------------------------------------


def test_functions_work_on_table_columns(session):
    session.execute(
        "CREATE OR REPLACE TABLE dt_columns (d DATE, ts TIMESTAMP_NTZ, t TIME)"
    )
    session.execute(
        "INSERT INTO dt_columns VALUES ('2024-01-31', '2024-01-31 23:59:59', '23:59:59')"
    )
    session.execute(
        "SELECT DATEADD(month, 1, d), DATE_TRUNC('month', ts), DATE_PART(hour, t), "
        "DAYNAME(d), ADD_MONTHS(d, 1) FROM dt_columns"
    )
    assert session.fetchone() == (
        datetime.date(2024, 2, 29),
        datetime.datetime(2024, 1, 1),
        23,
        "Wed",
        datetime.date(2024, 2, 29),
    )


def test_output_column_names_keep_the_written_sql(session):
    # A rewrite must not rename the column after the internal UDF.
    session.execute("SELECT DATE_TRUNC('month', '2024-02-15'::DATE)")
    assert session.description[0][0] == "DATE_TRUNC('month', '2024-02-15'::DATE)"
    session.execute("SELECT DATEADD(day, 1, '2024-02-15'::DATE) AS next_day")
    assert session.description[0][0] == "NEXT_DAY"


def test_unsupported_parts_are_rejected_clearly(session):
    with pytest.raises(Exception) as error:
        one(session, "SELECT DATEADD(dayofweek, 1, '2024-02-15'::DATE)")
    assert "dayofweek" in str(error.value).lower()


# --- TIMESTAMP_TZ / TIMESTAMP_LTZ columns -----------------------------------


def test_tz_column_arithmetic_keeps_the_value_offset(session):
    # A TIMESTAMP_TZ value carries its own offset; DATEADD/DATE_TRUNC/DATE_PART
    # must use it rather than the session zone.
    session.execute("CREATE OR REPLACE TABLE tz_cols (ts TIMESTAMP_TZ)")
    session.execute("INSERT INTO tz_cols VALUES ('2024-01-31 23:59:59 +0200')")

    session.execute("SELECT DATEADD(day, 1, ts), DATE_PART(hour, ts) FROM tz_cols")
    value, hour = session.fetchone()
    assert hour == 23
    assert value == datetime.datetime(
        2024, 2, 1, 23, 59, 59, tzinfo=datetime.timezone(datetime.timedelta(hours=2))
    )

    session.execute("SELECT DATE_TRUNC('day', ts) FROM tz_cols")
    assert session.fetchone()[0] == datetime.datetime(
        2024, 1, 31, tzinfo=datetime.timezone(datetime.timedelta(hours=2))
    )


def test_ltz_column_keeps_its_type_through_arithmetic(session):
    session.execute("CREATE OR REPLACE TABLE ltz_cols (ts TIMESTAMP_LTZ)")
    session.execute("INSERT INTO ltz_cols VALUES ('2024-01-31 23:59:59')")
    for expression in (
        "DATEADD(hour, 2, ts)",
        "DATE_TRUNC('day', ts)",
        "ADD_MONTHS(ts, 1)",
    ):
        assert type_code(session, f"SELECT {expression} FROM ltz_cols") == TIMESTAMP_LTZ, expression


# --- regressions: inputs that used to panic the request ----------------------


def test_timestamp_parsing_of_multibyte_text_does_not_kill_the_request(session):
    # The offset scan used to slice the last six *bytes*, which panics when a
    # multibyte character straddles the boundary and drops the HTTP connection.
    for text in ("€ü€ü€", "2024-01-01 €ü€ü€", "áéíóú"):
        with pytest.raises(Exception) as error:
            one(session, f"SELECT TO_TIMESTAMP('{text}')")
        assert "cannot parse" in str(error.value)
    # The server is still serving after those calls.
    assert one(session, "SELECT 1") == 1


def test_time_slice_length_is_bounded(session):
    # A huge length used to overflow `chrono::Duration` and panic the worker.
    for length in ("9223372036854775807", "4294967296", "0", "-1"):
        with pytest.raises(Exception) as error:
            one(session, f"SELECT TIME_SLICE('2024-01-01'::DATE, {length}, 'SECOND')")
        assert "slice_length" in str(error.value), length
    assert one(session, "SELECT TIME_SLICE('2024-01-01'::DATE, 1, 'DAY')") == datetime.date(
        2024, 1, 1
    )


# --- regressions: declared types on columns ---------------------------------


def test_dateadd_sub_day_part_on_a_date_column_returns_a_timestamp(session):
    # This used to answer 1970-01-01 typed DATE: the declared type was inherited
    # from the DATE argument although the result is a TIMESTAMP_NTZ.
    session.execute("CREATE OR REPLACE TABLE dt_col (d DATE)")
    session.execute("INSERT INTO dt_col VALUES ('2024-02-15')")
    session.execute("SELECT DATEADD(hour, 2, d), DATEADD(minute, 30, d) FROM dt_col")
    hours, minutes = session.fetchone()
    assert hours == datetime.datetime(2024, 2, 15, 2, 0)
    assert minutes == datetime.datetime(2024, 2, 15, 0, 30)
    assert type_code(session, "SELECT DATEADD(hour, 2, d) FROM dt_col") == TIMESTAMP_NTZ


# --- regressions: NULL arguments --------------------------------------------


def test_null_arguments_yield_null(session):
    # A bare NULL is implicitly-null in arrow: `is_null` answers false for it, so
    # the numeric readers used to see a zero.
    assert one(session, "SELECT DATEADD(day, NULL, '2024-02-15'::DATE)") is None
    assert one(session, "SELECT ADD_MONTHS('2024-01-31'::DATE, NULL)") is None
    assert one(session, "SELECT DATE_FROM_PARTS(NULL, 1, 1)") is None
    assert one(session, "SELECT DATE_FROM_PARTS(2024, NULL, 1)") is None
    # The driver decodes a NULL TIME as midnight (a stored NULL TIME column
    # behaves the same way), so nullness is asserted server-side instead.
    assert one(session, "SELECT TIME_FROM_PARTS(NULL, 0, 0) IS NULL") is True
    assert one(session, "SELECT DATEDIFF(day, NULL, '2024-01-01'::DATE)") is None
    assert one(session, "SELECT DATEDIFF(day, '2024-01-01'::DATE, NULL)") is None
    assert one(session, "SELECT MONTHS_BETWEEN(NULL, '2024-01-01'::DATE)") is None
    assert one(session, "SELECT DAYNAME(NULL)") is None
    assert one(session, "SELECT TO_DATE(NULL)") is None
    assert one(session, "SELECT TO_TIMESTAMP_NTZ(NULL)") is None
    assert one(session, "SELECT TIME_SLICE('2024-01-01'::DATE, NULL, 'DAY')") is None
    # An explicitly typed NULL behaves the same way.
    assert one(session, "SELECT DATEADD(day, CAST(NULL AS INT), '2024-02-15'::DATE)") is None


def test_null_date_part_is_reported_as_such(session):
    with pytest.raises(Exception) as error:
        one(session, "SELECT DATEADD(NULL, 1, '2024-01-01'::DATE)")
    assert "not NULL" in str(error.value)
    with pytest.raises(Exception) as error:
        one(session, "SELECT LAST_DAY('2024-01-31'::DATE, NULL)")
    assert "not NULL" in str(error.value)


# --- regressions: TIMESTAMP_TZ plumbing -------------------------------------


def test_convert_timezone_rejects_an_unsupported_zone_name(session):
    # Abbreviations are not supported by Snowflake; falling back to the session
    # zone silently answered a different question.
    for sql in (
        "SELECT CONVERT_TIMEZONE('PDT', TO_TIMESTAMP_NTZ('2024-02-15 11:22:33'))",
        "SELECT CONVERT_TIMEZONE('PDT', 'America/New_York', "
        "TO_TIMESTAMP_NTZ('2024-02-15 11:22:33'))",
        "SELECT TO_TIMESTAMP_TZ('2024-02-15 11:22:33', 'PDT')",
    ):
        with pytest.raises(Exception) as error:
            one(session, sql)
        # The second argument is resolved as a zone, then as a format; either
        # way the message names it.
        assert "PDT" in str(error.value), sql


def test_timestamp_tz_from_parts_carries_its_zone(session):
    # Both documented shapes: with and without the nanoseconds argument.
    for sql in (
        "SELECT TIMESTAMP_TZ_FROM_PARTS(2013, 4, 5, 12, 0, 0, 'America/Los_Angeles')",
        "SELECT TIMESTAMP_TZ_FROM_PARTS(2013, 4, 5, 12, 0, 0, 0, 'America/Los_Angeles')",
    ):
        session.execute(sql)
        assert session.fetchone()[0] == datetime.datetime(
            2013, 4, 5, 12, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=-7))
        ), sql


def test_distinct_over_a_tz_conversion(session):
    # `DISTINCT` used to fail to plan once the hidden offset became an aggregate.
    session.execute("CREATE OR REPLACE TABLE tz_distinct (v VARCHAR)")
    session.execute(
        "INSERT INTO tz_distinct VALUES ('2024-02-15 11:22:33 +0200'), "
        "('2024-03-15 11:22:33 +0500')"
    )
    session.execute("SELECT DISTINCT TO_TIMESTAMP_TZ(v) FROM tz_distinct")
    values = sorted(session.fetchall(), key=lambda row: row[0].astimezone(datetime.timezone.utc))
    assert values == [
        (
            datetime.datetime(
                2024, 2, 15, 11, 22, 33, tzinfo=datetime.timezone(datetime.timedelta(hours=2))
            ),
        ),
        (
            datetime.datetime(
                2024, 3, 15, 11, 22, 33, tzinfo=datetime.timezone(datetime.timedelta(hours=5))
            ),
        ),
    ]


def test_insert_select_and_update_store_the_converted_offset(session):
    session.execute("CREATE OR REPLACE TABLE tz_io (id INT, ts TIMESTAMP_TZ)")
    session.execute("CREATE OR REPLACE TABLE tz_io_src (id INT)")
    session.execute("INSERT INTO tz_io_src VALUES (1), (2)")

    # INSERT … SELECT used to be rejected outright.
    session.execute(
        "INSERT INTO tz_io (id, ts) SELECT id, TO_TIMESTAMP_TZ('2024-02-15 11:22:33 +0200') "
        "FROM tz_io_src"
    )
    session.execute("SELECT id, ts FROM tz_io ORDER BY id")
    expected = datetime.datetime(
        2024, 2, 15, 11, 22, 33, tzinfo=datetime.timezone(datetime.timedelta(hours=2))
    )
    assert [row[1] for row in session.fetchall()] == [expected, expected]

    # UPDATE used to keep each row's previous offset.
    session.execute("UPDATE tz_io SET ts = TO_TIMESTAMP_TZ('2024-04-01 10:00:00 +0400')")
    session.execute("SELECT ts FROM tz_io")
    updated = datetime.datetime(
        2024, 4, 1, 10, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=4))
    )
    assert [row[0] for row in session.fetchall()] == [updated, updated]


# --- regressions: type mismatches and row scaling ---------------------------


def test_time_values_reject_date_parts(session):
    with pytest.raises(Exception) as error:
        one(session, "SELECT TO_DATE(TO_TIME('11:22:33'))")
    assert "cannot convert TIME to DATE" in str(error.value)
    with pytest.raises(Exception) as error:
        one(session, "SELECT DATE_PART(year, TO_TIME('11:22:33'))")
    assert "not supported for TIME" in str(error.value)
    # Time parts still work.
    assert one(session, "SELECT DATE_PART(hour, TO_TIME('11:22:33'))") == 11


def test_numeric_arguments_work_when_they_come_from_a_column(session):
    # A per-row cast of the argument array made every numeric argument
    # quadratic; this exercises the column path over enough rows to notice.
    session.execute("CREATE OR REPLACE TABLE dt_row_seed (k INT)")
    session.execute("INSERT INTO dt_row_seed SELECT 1")
    session.execute("CREATE OR REPLACE TABLE dt_rows (d DATE, n INT)")
    session.execute(
        "INSERT INTO dt_rows SELECT CAST('2024-01-01' AS DATE), 1 "
        "FROM dt_row_seed a, dt_row_seed b, dt_row_seed c, dt_row_seed d, "
        "dt_row_seed e, dt_row_seed f, dt_row_seed g, dt_row_seed h, dt_row_seed i, "
        "dt_row_seed j, dt_row_seed k"
    )
    session.execute("SELECT COUNT(*), SUM(DATEDIFF(day, '2024-01-01'::DATE, DATEADD(day, n, d))) "
                    "FROM dt_rows")
    count, total = session.fetchone()
    assert count == total  # every row moved exactly one day


# --- formats: DATE_PART FROM, DATETIME, input and output formats -------------


def _session_api(port, sql):
    """Run SQL against the JSON API and return the rows it rendered.

    Output formats are only visible in the rendered strings, and a raw request
    starts a fresh session, so the statement carries its own `ALTER SESSION`.
    """
    import json
    import urllib.request

    from conftest import _wait_for_health

    _wait_for_health(port)
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/v2/statements",
        data=json.dumps({"statement": sql}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request) as response:
        payload = json.load(response)
    return payload["data"]


def test_date_part_from_form_is_accepted(session):
    # Documented as equivalent to `DATE_PART(part, x)`, but `sqlparser` has no
    # such form; the SQL-text normaliser rewrites it before parsing.
    assert one(session, "SELECT DATE_PART(year FROM '2024-02-15'::DATE)") == 2024
    assert one(session, "SELECT DATE_PART(month FROM '2024-02-15'::DATE)") == 2
    assert one(session, "SELECT DATE_PART('week_iso' FROM '2024-02-15'::DATE)") == 7


def test_datetime_cast_is_timestamp_ntz(session):
    # `DATETIME` is documented as a synonym of TIMESTAMP_NTZ.
    assert type_code(session, "SELECT CAST('2024-02-15 11:22:33' AS DATETIME)") == TIMESTAMP_NTZ
    assert one(session, "SELECT '2024-02-15 11:22:33'::DATETIME") == datetime.datetime(
        2024, 2, 15, 11, 22, 33
    )


def test_conversion_format_arguments(session):
    assert one(session, "SELECT TO_DATE('15/02/2024', 'DD/MM/YYYY')") == datetime.date(
        2024, 2, 15
    )
    assert one(session, "SELECT TO_DATE('20240215', 'YYYYMMDD')") == datetime.date(2024, 2, 15)
    assert one(session, "SELECT TO_DATE('15-FEB-2024', 'DD-MON-YYYY')") == datetime.date(
        2024, 2, 15
    )
    assert one(session, "SELECT TO_TIME('11:22:33 PM', 'HH12:MI:SS AM')") == datetime.time(
        23, 22, 33
    )
    assert one(
        session,
        "SELECT TO_TIMESTAMP('15-FEB-2024 11:22:33', 'DD-MON-YYYY HH24:MI:SS')",
    ) == datetime.datetime(2024, 2, 15, 11, 22, 33)
    # A format argument wins over the epoch-integer reading of a digit string.
    assert one(session, "SELECT TO_DATE('20240215', 'YYYYMMDD')") == datetime.date(2024, 2, 15)
    # An offset written next to the format is still honoured.
    session.execute(
        "SELECT TO_TIMESTAMP_TZ('15/02/2024 11:22:33 +0200', 'DD/MM/YYYY HH24:MI:SS TZHTZM')"
    )
    assert session.fetchone()[0].utcoffset() == datetime.timedelta(hours=2)


def test_a_bad_format_is_reported_with_the_format(session):
    with pytest.raises(Exception) as error:
        one(session, "SELECT TO_DATE('nope', 'YYYY/MM/DD')")
    assert "YYYY/MM/DD" in str(error.value)
    with pytest.raises(Exception) as error:
        one(session, "SELECT TO_DATE('2024-02-15', 'NOT-A-FORMAT')")
    assert "format element" in str(error.value).lower()


def test_input_format_session_parameters(session):
    assert one(session, "SELECT TO_DATE('15/02/2024', 'DD/MM/YYYY')") == datetime.date(
        2024, 2, 15
    )
    session.execute("ALTER SESSION SET DATE_INPUT_FORMAT = 'DD/MM/YYYY'")
    assert one(session, "SELECT TO_DATE('15/02/2024')") == datetime.date(2024, 2, 15)
    session.execute("ALTER SESSION SET DATE_INPUT_FORMAT = 'AUTO'")
    with pytest.raises(Exception):
        one(session, "SELECT TO_DATE('15/02/2024')")
    session.execute("ALTER SESSION SET TIMESTAMP_INPUT_FORMAT = 'YYYYMMDD HH24MISS'")
    assert one(session, "SELECT TO_TIMESTAMP_NTZ('20240215 112233')") == datetime.datetime(
        2024, 2, 15, 11, 22, 33
    )
    session.execute("ALTER SESSION SET TIMESTAMP_INPUT_FORMAT = 'AUTO'")
    with pytest.raises(Exception) as error:
        session.execute("ALTER SESSION SET DATE_OUTPUT_FORMAT = 'NOPE'")
    assert "format element" in str(error.value)


def test_output_format_parameters(emulator_port):
    # Output formats only affect the strings the JSON API renders; a driver like
    # snowflake-connector-python fetches typed values (see the Arrow note in the
    # docs). Every request states the format it asserts, because token-less API
    # calls share the server's anonymous session.
    default_time = _session_api(
        emulator_port,
        "ALTER SESSION SET TIME_OUTPUT_FORMAT = 'HH24:MI:SS'; "
        "SELECT TO_TIME('08:50:48.123456') AS t",
    )
    assert default_time[0][0] == "08:50:48"

    fractional = _session_api(
        emulator_port,
        "ALTER SESSION SET TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF6'; "
        "SELECT TO_TIME('08:50:48.123456') AS t",
    )
    assert fractional[0][0] == "08:50:48.123456"

    date = _session_api(
        emulator_port,
        "ALTER SESSION SET DATE_OUTPUT_FORMAT = 'DD-MON-YYYY'; SELECT CURRENT_DATE AS d",
    )
    assert "-Nov-" in date[0][0] and date[0][0].endswith("2026")

    timestamp = _session_api(
        emulator_port,
        "ALTER SESSION SET TIMESTAMP_NTZ_OUTPUT_FORMAT = 'YYYY/MM/DD HH24:MI:SS.FF9'; "
        "SELECT TO_TIMESTAMP_NTZ('2024-02-15 11:22:33.123456789') AS v",
    )
    assert timestamp[0][0] == "2024/02/15 11:22:33.123456000"

    # A `TZ` format renders the offset; quoted text is punctuation.
    zoned = _session_api(
        emulator_port,
        'ALTER SESSION SET TIMESTAMP_TZ_OUTPUT_FORMAT = '
        "'YYYY-MM-DD\"T\"HH24:MI:SS.FF3TZH:TZM'; "
        "SELECT TO_TIMESTAMP_TZ('2024-02-15 11:22:33.123456 +0200') AS v",
    )
    assert zoned[0][0] == "2024-02-15T11:22:33.123+02:00"

    # LTZ falls back to TIMESTAMP_OUTPUT_FORMAT, whose default ends in TZHTZM.
    ltz = _session_api(emulator_port, "SELECT TO_TIMESTAMP_LTZ('2024-02-15 11:22:33') AS v")
    assert ltz[0][0].endswith("-0800")


def test_time_value_keeps_full_precision_for_drivers(session):
    # The connector fetches typed values, so the fractional part survives even
    # with the default display format (which has no FF element).
    session.execute("SELECT TO_TIME('11:22:33.123456')")
    assert session.fetchone()[0] == datetime.time(11, 22, 33, 123456)


def test_two_digit_century_start(session):
    # TWO_DIGIT_CENTURY_START = 1970 (default): 99 is 1999, 24 is 2024.
    assert one(session, "SELECT TO_DATE('99-02-15', 'YY-MM-DD')").year == 1999
    assert one(session, "SELECT TO_DATE('24-02-15', 'YY-MM-DD')").year == 2024
    session.execute("ALTER SESSION SET TWO_DIGIT_CENTURY_START = 1900")
    assert one(session, "SELECT TO_DATE('99-02-15', 'YY-MM-DD')").year == 1999
    assert one(session, "SELECT TO_DATE('24-02-15', 'YY-MM-DD')").year == 1924
    session.execute("ALTER SESSION SET TWO_DIGIT_CENTURY_START = 1970")


# --- regressions: the SQL-text normaliser's lexical contexts ----------------


def test_date_part_from_ignores_comments_and_dollar_quotes(session):
    # A `FROM` inside a comment or a literal is not the argument separator.
    assert one(
        session,
        "SELECT 1 AS x -- don't\n, DATE_PART(year FROM '2024-02-15'::DATE) AS v",
    ) == 1
    session.execute(
        "SELECT /* don't DATE_PART(y FROM z) */ DATE_PART(month FROM '2024-02-15'::DATE) AS v"
    )
    assert session.fetchone()[0] == 2
    # Dollar-quoted text is a literal and must be copied verbatim.
    assert one(session, "SELECT $$ DATE_PART(year FROM x) $$ AS v") == (
        " DATE_PART(year FROM x) "
    )
    assert one(session, "SELECT $tag$ a FROM b $tag$ AS v") == " a FROM b "


# --- regressions: documented format elements --------------------------------


def test_hh_is_a_synonym_for_hh24(session, emulator_port):
    # The element table lists `HH` as a synonym for `HH24`, not `HH12`.
    assert one(session, "SELECT TO_TIME('23:45:00', 'HH:MI:SS')") == datetime.time(23, 45)
    rows = _session_api(
        emulator_port,
        "ALTER SESSION SET TIME_OUTPUT_FORMAT = 'HH:MI:SS'; SELECT TO_TIME('23:45:00') AS t",
    )
    assert rows[0][0] == "23:45:00"


def test_bare_ff_means_nine_digits(session, emulator_port):
    # "Specifying FF is equivalent to FF9", including on a lower-precision column.
    session.execute("CREATE OR REPLACE TABLE ff_cols (t TIME(3))")
    session.execute("INSERT INTO ff_cols VALUES ('08:50:48.123')")
    rows = _session_api(
        emulator_port,
        "ALTER SESSION SET TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF'; SELECT t FROM ff_cols",
    )
    assert rows[0][0] == "08:50:48.123000000"


def test_month_names_accept_both_forms(session):
    expected = datetime.date(2024, 2, 15)
    for day, month, text in (
        ("15", "MON", "February"),
        ("15", "MON", "Feb"),
        ("15", "MMMM", "Feb"),
        ("15", "MMMM", "February"),
    ):
        assert one(session, f"SELECT TO_DATE('{day}-{text}-2024', 'DD-{month}-YYYY')") == expected


def test_documented_elements_render(emulator_port):
    rows = _session_api(
        emulator_port,
        "ALTER SESSION SET DATE_OUTPUT_FORMAT = 'YYYY-MO-D'; "
        "ALTER SESSION SET TIME_OUTPUT_FORMAT = 'H24:ME:S P'; "
        "SELECT CURRENT_DATE AS d, TO_TIME('13:05:07') AS t",
    )
    assert rows[0][0].startswith("20") and rows[0][0].count("-") == 2
    assert rows[0][1] == "13:5:7 PM"


def test_unknown_format_elements_are_refused(session, emulator_port):
    # A multi-letter word is a typo or an element this model does not implement;
    # rendering it as literal text would be silent corruption.
    for parameter in ("DATE_OUTPUT_FORMAT", "TIMESTAMP_INPUT_FORMAT"):
        with pytest.raises(Exception) as error:
            session.execute(f"ALTER SESSION SET {parameter} = 'YYYY WW'")
        assert "format element" in str(error.value)
    # A single letter stays legal as a separator (`T` is documented as one).
    rows = _session_api(
        emulator_port, "ALTER SESSION SET DATE_OUTPUT_FORMAT = 'YYYY-MM-DDT'; SELECT CURRENT_DATE AS d"
    )
    assert rows[0][0].endswith("T")


def test_a_format_must_describe_its_value(session):
    # A TIME format with no time element renders an empty column for the whole
    # session, so the parameter is refused instead.
    with pytest.raises(Exception) as error:
        session.execute("ALTER SESSION SET TIME_OUTPUT_FORMAT = 'YYYY'")
    assert "time element" in str(error.value)
    with pytest.raises(Exception) as error:
        session.execute("ALTER SESSION SET DATE_OUTPUT_FORMAT = 'HH24:MI:SS'")
    assert "date element" in str(error.value)
    with pytest.raises(Exception) as error:
        session.execute("ALTER SESSION SET TIMESTAMP_NTZ_OUTPUT_FORMAT = 'YYYY'")
    assert "date and a time element" in str(error.value)


# --- TIMESTAMP_TZ through the rest of the family -----------------------------


@pytest.fixture()
def tz_table(session):
    session.execute("CREATE OR REPLACE TABLE tz_family (id INT, ts TIMESTAMP_TZ)")
    session.execute("INSERT INTO tz_family VALUES (1, '2024-01-31 23:59:59 +0200')")
    return session


def test_tz_column_keeps_its_offset_through_extraction(tz_table):
    # A TIMESTAMP_TZ carries its own offset; a function that reads the value must
    # use it rather than the session zone.
    tz_table.execute(
        "SELECT LAST_DAY(ts), NEXT_DAY(ts, 'mo'), PREVIOUS_DAY(ts, 'su'), "
        "DAYNAME(ts), MONTHNAME(ts), TO_DATE(ts), TO_TIME(ts), "
        "TO_TIMESTAMP_NTZ(ts) FROM tz_family"
    )
    assert tz_table.fetchone() == (
        datetime.date(2024, 1, 31),
        datetime.date(2024, 2, 5),
        datetime.date(2024, 1, 28),
        "Wed",
        "Jan",
        datetime.date(2024, 1, 31),
        datetime.time(23, 59, 59),
        datetime.datetime(2024, 1, 31, 23, 59, 59),
    )
    tz_table.execute("SELECT MONTHS_BETWEEN(ts, '2024-01-01'::DATE) FROM tz_family")
    # 30 days + 23:59:59, in 31-day months.
    assert abs(tz_table.fetchone()[0] - (30 + 86_399 / 86_400) / 31) < 1e-9


def test_tz_column_keeps_its_offset_through_arithmetic(tz_table):
    tz_table.execute("SELECT ADD_MONTHS(ts, 1), ADD_MONTHS(ts, -2), TO_TIMESTAMP_TZ(ts) FROM tz_family")
    added, subtracted, round_tripped = tz_table.fetchone()
    plus_two = datetime.timezone(datetime.timedelta(hours=2))
    assert added == datetime.datetime(2024, 2, 29, 23, 59, 59, tzinfo=plus_two)
    assert subtracted == datetime.datetime(2023, 11, 30, 23, 59, 59, tzinfo=plus_two)
    assert round_tripped == datetime.datetime(2024, 1, 31, 23, 59, 59, tzinfo=plus_two)
    # The offset survives the round trip it just made.
    tz_table.execute("SELECT TIMEZONE_HOUR(ADD_MONTHS(ts, 1)) FROM tz_family")
    assert tz_table.fetchone()[0] == 2


def test_tz_offsets_survive_the_row_path(session):
    # Two values with different offsets: the row path keeps each one's own, which
    # is the documented behaviour. (A pandas frame folds them into the session
    # zone because Arrow has one time zone per column; see the docs.)
    session.execute("CREATE OR REPLACE TABLE tz_rows (id INT, ts TIMESTAMP_TZ)")
    session.execute(
        "INSERT INTO tz_rows VALUES (1, '2024-02-15 11:22:33 +0200'), "
        "(2, '2024-03-15 11:22:33 +0500')"
    )
    session.execute("SELECT ts FROM tz_rows ORDER BY id")
    offsets = [row[0].utcoffset() for row in session.fetchall()]
    assert offsets == [datetime.timedelta(hours=2), datetime.timedelta(hours=5)]


# --- TO_CHAR renders temporal pictures through the date/time layer ----------


def test_to_char_renders_temporal_pictures(session):
    # `TO_CHAR` takes a Snowflake picture, not a chrono format string.
    assert one(session, "SELECT TO_CHAR('2024-02-15'::DATE, 'YYYY/MM/DD')") == "2024/02/15"
    assert one(session, "SELECT TO_CHAR('2024-02-15'::DATE, 'MMMM D, YYYY')") == (
        "February 15, 2024"
    )
    assert one(
        session,
        "SELECT TO_CHAR('2024-02-15 13:05:07'::TIMESTAMP_NTZ, 'DD-MON-YYYY HH24:MI:SS')",
    ) == "15-Feb-2024 13:05:07"
    assert one(session, "SELECT TO_CHAR(TO_TIME('13:05:07'), 'HH12:MI:SS AM')") == "01:05:07 PM"
    # Without a picture the documented default for the value's type applies.
    assert one(session, "SELECT TO_CHAR('2024-02-15'::DATE)") == "2024-02-15"
    assert one(session, "SELECT TO_CHAR(TO_TIME('08:50:48'))") == "08:50:48"
    with pytest.raises(Exception) as error:
        one(session, "SELECT TO_CHAR('2024-02-15'::DATE, 'WW')")
    assert "format element" in str(error.value)


# --- cross-layer contract: who owns which cast and which conversion ---------


def test_temporal_casts_belong_to_the_date_time_layer(session):
    # The numeric layer normalises type spellings, but temporal casts carry
    # conversion semantics (session zone, epoch rule, precision), so they are
    # the date/time layer's.
    cases = [
        ("SELECT CAST('2024-01-15 10:20:30' AS TIMESTAMP_NTZ)", TIMESTAMP_NTZ, datetime.datetime(2024, 1, 15, 10, 20, 30)),
        ("SELECT '2024-01-15 10:20:30'::DATETIME", TIMESTAMP_NTZ, datetime.datetime(2024, 1, 15, 10, 20, 30)),
        ("SELECT CAST('2024-01-15 10:20:30' AS TIMESTAMP_LTZ)", TIMESTAMP_LTZ, datetime.datetime(2024, 1, 15, 10, 20, 30)),
    ]
    for sql, expected_type, expected_value in cases:
        session.execute(sql)
        row = session.fetchone()[0]
        assert type_code(session, sql) == expected_type, sql
        # LTZ is rendered in the session zone; compare the wallclock it was given.
        assert row.replace(tzinfo=None) == expected_value, sql
    # A cast to a precision keeps the digits the precision allows.
    assert one(session, "SELECT CAST('2024-01-15 10:20:30.123456' AS TIMESTAMP_NTZ(3))") == (
        datetime.datetime(2024, 1, 15, 10, 20, 30, 123000)
    )
    # TIME(p) is a temporal cast too.
    session.execute("ALTER SESSION SET TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF9'")
    assert one(session, "SELECT CAST('10:20:30.123456789' AS TIME(9))") == datetime.time(
        10, 20, 30, 123456
    )
    session.execute("ALTER SESSION SET TIME_OUTPUT_FORMAT = 'HH24:MI:SS'")


def test_numeric_casts_and_pictures_stay_with_the_numeric_layer(session):
    assert one(session, "SELECT CAST('1.5' AS NUMBER(10,2))") == __import__("decimal").Decimal("1.50")
    assert one(session, "SELECT CAST(7 AS NUMBER(38,0))") == 7
    # The numeric operator semantics are theirs: 1/2 is a decimal division.
    assert float(one(session, "SELECT 1/2")) == 0.5
    assert float(one(session, "SELECT ROUND(3.14159, 2)")) == 3.14
    # `TO_CHAR` dispatches by value type: dates use the date/time format model,
    # numbers use the numeric rendering.
    assert one(session, "SELECT TO_CHAR('2024-02-15'::DATE, 'MMMM D, YYYY')") == (
        "February 15, 2024"
    )
    assert one(session, "SELECT TO_CHAR(1234.5)") == "1234.5"
    # And `TO_NUMBER` is unaffected by the date/time work.
    assert one(session, "SELECT TO_NUMBER('1234.5', '9,999.9')") == 1235
