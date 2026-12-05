"""
Chronos - Robust, Calendar-Aware Date & Time Parsing for Dirty Retail Feeds.

Supported OrderDate formats (verified empirically against data/raw/shop_sales_dirty_dataset.csv):
  1. ISO-8601:          YYYY-MM-DD       (e.g. 2025-09-05)
  2. Day-first slash:   DD/MM/YYYY       (e.g. 16/06/2025; dataset-wide audit: 70 rows have part1>12, 0 have part2>12)
  3. US 2-digit dash:   MM-DD-YY         (e.g. 05-10-24; dataset-wide audit: 86 rows have part2>12, 0 have part1>12)
  4. Month-name text:   Mon DD, YYYY     (e.g. Oct 23, 2025)

Supported OrderTime formats:
  1. Standard 24-hour:  HH:MM:SS         (e.g. 16:02:56)
  2. Informal keywords: 'noon' -> 12:00:00, 'midnight' -> 00:00:00
  3. 12-hour clock:     '8pm' -> 20:00:00, '9:5 AM' -> 09:05:00

Explicitly rejects:
  - Missing / blank / sentinel strings ('not_recorded', 'NULL', 'N/A')
  - Impossible calendar dates (e.g. 31/02/2025, 2025-02-29, 2025-13-40)
  - Ambiguous 2-digit dash dates when strict_ambiguity=True
"""

import re
from datetime import date, datetime, time

MISSING_SENTINELS = {"", "null", "n/a", "na", "none", "nan", "unknown", "not_recorded"}

_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
_SLASH_DATE_RE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})$")
_DASH_2Y_RE = re.compile(r"^(\d{1,2})-(\d{1,2})-(\d{2})$")
_MONTH_NAME_RE = re.compile(r"^[A-Za-z]{3}\s+\d{1,2},\s+\d{4}$")

_STD_TIME_RE = re.compile(r"^(\d{1,2}):(\d{2}):(\d{2})$")
_AMPM_HM_RE = re.compile(r"^(\d{1,2})(?::(\d{1,2}))?\s*(am|pm)$", re.IGNORECASE)


def parse_retail_date(
    raw_date: str | None,
    *,
    strict_ambiguity: bool = False,
) -> tuple[bool, str | None, date | None]:
    """
    Parses a raw retail OrderDate string into a calendar-validated datetime.date.

    Args:
        raw_date: Raw date string from CSV.
        strict_ambiguity: If True, rejects 2-digit dash dates where both month and day <= 12
            with 'AMBIGUOUS_DATE_FORMAT' instead of applying the dataset-verified MM-DD-YY convention.

    Returns:
        tuple[bool, str | None, date | None]: (is_valid, rejection_reason, parsed_date)
    """
    if raw_date is None:
        return False, "NULL_DATE", None

    s = str(raw_date).strip()
    if s.lower() in MISSING_SENTINELS:
        return False, "NULL_OR_SENTINEL_DATE", None

    # 1. ISO YYYY-MM-DD
    m = _ISO_DATE_RE.match(s)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return True, None, date(y, mo, d)
        except ValueError:
            return False, "INVALID_CALENDAR_DATE", None

    # 2. Slash DD/MM/YYYY (dataset convention verified: 70 rows have part1>12, 0 have part2>12)
    m = _SLASH_DATE_RE.match(s)
    if m:
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return True, None, date(y, mo, d)
        except ValueError:
            return False, "INVALID_CALENDAR_DATE", None

    # 3. Dash MM-DD-YY (dataset convention verified: 86 rows have part2>12, 0 have part1>12)
    m = _DASH_2Y_RE.match(s)
    if m:
        p1, p2, yy = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if strict_ambiguity and p1 <= 12 and p2 <= 12 and p1 != p2:
            return False, "AMBIGUOUS_DATE_FORMAT", None
        y = 2000 + yy
        try:
            return True, None, date(y, p1, p2)
        except ValueError:
            return False, "INVALID_CALENDAR_DATE", None

    # 4. Month name 'Oct 23, 2025'
    if _MONTH_NAME_RE.match(s):
        try:
            return True, None, datetime.strptime(s, "%b %d, %Y").date()
        except ValueError:
            return False, "INVALID_CALENDAR_DATE", None

    return False, "INVALID_DATE_FORMAT", None


def parse_retail_time(raw_time: str | None) -> tuple[bool, str | None, time | None]:
    """
    Parses a raw retail OrderTime string into a validated datetime.time.
    Supports HH:MM:SS, 'noon', 'midnight', '8pm', and '9:5 AM'.
    """
    if raw_time is None:
        return False, "NULL_TIME", None

    s = str(raw_time).strip()
    if s.lower() in MISSING_SENTINELS:
        return False, "NULL_TIME", None

    low = s.lower()
    if low == "noon":
        return True, None, time(12, 0, 0)
    if low == "midnight":
        return True, None, time(0, 0, 0)

    m = _STD_TIME_RE.match(s)
    if m:
        hh, mm, ss = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return True, None, time(hh, mm, ss)
        except ValueError:
            return False, "INVALID_TIME_VALUE", None

    m = _AMPM_HM_RE.match(s)
    if m:
        hh = int(m.group(1))
        mm = int(m.group(2)) if m.group(2) is not None else 0
        meridiem = m.group(3).lower()
        if not (1 <= hh <= 12) or not (0 <= mm <= 59):
            return False, "INVALID_TIME_VALUE", None
        if meridiem == "am":
            hh = 0 if hh == 12 else hh
        else:
            hh = 12 if hh == 12 else hh + 12
        return True, None, time(hh, mm, 0)

    return False, "INVALID_TIME_FORMAT", None


def parse_retail_timestamp(
    raw_date: str | None,
    raw_time: str | None,
    *,
    strict_ambiguity: bool = False,
) -> tuple[bool, str | None, str | None, datetime | None]:
    """
    Parses raw retail OrderDate + OrderTime into a normalized ISO timestamp string
    ('YYYY-MM-DD HH:MM:SS') and datetime object.

    Returns:
        tuple[bool, str | None, str | None, datetime | None]:
            (is_valid, rejection_reason, iso_timestamp_str, parsed_datetime)
    """
    d_ok, d_err, parsed_d = parse_retail_date(raw_date, strict_ambiguity=strict_ambiguity)
    if not d_ok or parsed_d is None:
        return False, d_err, None, None

    t_ok, t_err, parsed_t = parse_retail_time(raw_time)
    if not t_ok or parsed_t is None:
        return False, t_err, None, None

    dt = datetime.combine(parsed_d, parsed_t)
    return True, None, dt.strftime("%Y-%m-%d %H:%M:%S"), dt


def assign_quarter_batch(parsed_dt: datetime | None) -> str:
    """
    Assigns a deterministic batch name based on the actual parsed transaction date.
    Unparseable dates are NEVER assigned to a real quarterly batch; they are routed
    to 'batch_unparsed_quarantine' for explicit quarantine auditing.
    """
    if parsed_dt is None:
        return "batch_unparsed_quarantine"
    quarter = (parsed_dt.month - 1) // 3 + 1
    return f"batch_{parsed_dt.year}_q{quarter}"
