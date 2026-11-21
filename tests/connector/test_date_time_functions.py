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
