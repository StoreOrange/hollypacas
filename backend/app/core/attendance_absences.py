"""Shared rule for completed Central workdays with no clock events."""
from datetime import datetime


def central_branch(branch):
    return bool(branch and (branch.code or '').strip().lower() == 'central')


def expected_minutes(policy, day):
    if day.weekday() != 5:
        return max(1, int(policy.expected_daily_minutes or 480))
    start = policy.weekday_start.hour * 60 + policy.weekday_start.minute
    end = policy.saturday_overtime_start.hour * 60 + policy.saturday_overtime_start.minute
    span = max(0, end-start)
    pause = int(policy.break_minutes or 0) if span >= int(policy.break_after_minutes or 0) else 0
    return max(0, span-pause)


def missing_minutes(day, *, now, policy, branch, employee_start=None, employee_end=None,
                    has_punches=False, holiday=False, vacation=False, override=None):
    if not central_branch(branch) or has_punches or holiday or vacation or day.weekday() == 6:
        return 0
    if (employee_start and day < employee_start) or (employee_end and day > employee_end):
        return 0
    cutoff = policy.saturday_overtime_start if day.weekday() == 5 else policy.weekday_overtime_start
    if day > now.date() or (day == now.date() and now.time() < cutoff):
        return 0
    if override and (override.full_day_justified or override.waive_lateness):
        return 0
    justified = max(0, int(override.justified_minutes or 0)) if override else 0
    return max(0, expected_minutes(policy, day)-justified)
