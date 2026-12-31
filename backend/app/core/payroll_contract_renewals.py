"""Explicit renewals preserve paid settlements, debt evidence and historical payroll."""
import json
from datetime import timedelta
from decimal import Decimal
from sqlalchemy import or_
from ..models.payroll import PayrollContractRenewal, PayrollSettlement


def payroll_start(db, profile, as_of):
    """Use the contract valid at the period cutoff, including pre-renewal payroll."""
    renewal = db.query(PayrollContractRenewal).filter(
        PayrollContractRenewal.employee_id == profile.employee_id,
        PayrollContractRenewal.new_start > as_of,
    ).order_by(PayrollContractRenewal.new_start).first()
    return renewal.previous_start if renewal else profile.contract_start or profile.employee.hire_date


def blocking_settlements(db, profile):
    query = db.query(PayrollSettlement).filter(
        PayrollSettlement.employee_id == profile.employee_id,
        PayrollSettlement.status.in_(['DRAFT', 'PAID']))
    renewal = db.query(PayrollContractRenewal).filter_by(
        employee_id=profile.employee_id, new_start=profile.contract_start).first()
    if renewal:
        query = query.filter(or_(PayrollSettlement.status == 'DRAFT',
                                 PayrollSettlement.termination_date >= renewal.new_start))
    return query


def renew(db, profile, settlement, new_start, actor, reason):
    """Caller holds the payroll lock and commits the complete reviewed operation."""
    if db.query(PayrollContractRenewal).filter_by(settlement_id=settlement.id).first():
        raise ValueError('Esta liquidación ya tiene una renovación registrada')
    if (settlement.status != 'PAID' or settlement.employee_id != profile.employee_id
            or settlement.branch_id != profile.employee.branch_id
            or new_start != settlement.termination_date + timedelta(days=1)):
        raise ValueError('La renovación requiere una liquidación pagada hasta el día anterior')
    if (profile.active or profile.employee.status != 'TERMINATED'
            or profile.employee.termination_date != settlement.termination_date):
        raise ValueError('Revisa el estado del contrato que se va a renovar')
    if not profile.contract_start or profile.monthly_salary <= 0 or profile.currency != 'NIO':
        raise ValueError('Revisa la fecha inicial y el salario del contrato')
    if not settlement.apply_seniority:
        raise ValueError('La liquidación no cerró la antigüedad; requiere revisión')
    for field in ('vacation_paid_through', 'bonus_paid_through', 'seniority_paid_through'):
        if getattr(profile, field) != settlement.termination_date:
            raise ValueError('La liquidación no cerró todos los acumulados al corte')
    before = dict(employee_status=profile.employee.status,
                  termination_date=profile.employee.termination_date,
                  hire_date=profile.employee.hire_date,
                  contract_start=profile.contract_start, active=profile.active,
                  monthly_salary=profile.monthly_salary)
    record = PayrollContractRenewal(employee_id=profile.employee_id, settlement_id=settlement.id,
        previous_start=profile.contract_start, new_start=new_start,
        before_json=json.dumps(before, default=str), reason=reason, recorded_by=actor)
    db.add(record)
    profile.contract_start = new_start
    # The original hiring date remains historical. The salary profile defines this renewal.
    profile.active = True
    profile.employee.status = 'ACTIVE'
    profile.employee.termination_date = None
    from ..routers.payroll import _debt_paid
    from ..models.payroll import PayrollEmployeeDeduction
    for debt in db.query(PayrollEmployeeDeduction).filter_by(employee_id=profile.employee_id).all():
        paid, _ = _debt_paid(db, debt.id)
        if Decimal(debt.original_amount) - paid <= 0:
            debt.status = 'COMPLETED'
    db.flush()
    return record
