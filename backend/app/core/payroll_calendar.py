"""Shared inclusive 30/360 calendar for labor benefits; never rounds daily accrual."""
from calendar import monthrange


def commercial_days(start, end):
    if not start or not end or end < start:
        return 0
    def day(value):
        return 30 if value.day == monthrange(value.year, value.month)[1] else min(value.day, 30)
    return max(0, (end.year-start.year)*360 + (end.month-start.month)*30 + day(end)-day(start)+1)
