"""Salary days for standard semimonthly payroll (15 days per full half-month)."""
from calendar import monthrange
from .payroll_calendar import commercial_days


def is_fortnight(period):
    start, end = period.date_from, period.date_to
    return ((start.year, start.month) == (end.year, end.month)
            and ((start.day == 1 and end.day == 15)
                 or (start.day == 16 and end.day == monthrange(end.year, end.month)[1])))


def payable_days(period, start=None, cutoff=None):
    start = max(period.date_from, start or period.date_from)
    end = min(period.date_to, cutoff or period.date_to)
    if end < start:
        return 0
    if is_fortnight(period):
        return min(15, commercial_days(start, end))
    return (end - start).days + 1
