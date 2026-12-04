"""Explain full-period vacation less recorded payments without changing paid balances."""
from datetime import timedelta
from decimal import Decimal
from .payroll_benefits import month_days,money
from ..models.payroll import PayrollVacationMovement


def build(db,row):
    if row.service_days<=0:return None
    start=row.termination_date-timedelta(days=row.service_days-1)
    gross=money(month_days(start,row.termination_date)*Decimal(row.salary_snapshot)/30)
    movements=db.query(PayrollVacationMovement).filter(PayrollVacationMovement.employee_id==row.employee_id,PayrollVacationMovement.status=='ACTIVE',PayrollVacationMovement.effective_date>=start,PayrollVacationMovement.effective_date<=row.termination_date,PayrollVacationMovement.kind.in_(['CASH','REST'])).order_by(PayrollVacationMovement.effective_date,PayrollVacationMovement.id).all()
    paid=sum((Decimal(m.amount) for m in movements if m.kind=='CASH'),Decimal(0))
    rest=money(sum((Decimal(m.days) for m in movements if m.kind=='REST'),Decimal(0))*Decimal(row.salary_snapshot)/30)
    # Never invent a historical adjustment to force a reconciliation (salary changes,
    # legacy paid-through dates or incomplete records need their own review).
    if money(gross-paid-rest)!=money(row.vacation_amount):return None
    return dict(start=start,end=row.termination_date,gross=gross,paid=money(paid),rest=rest,pending=money(row.vacation_amount),payment_dates=sorted({m.effective_date for m in movements if m.kind=='CASH'}))
