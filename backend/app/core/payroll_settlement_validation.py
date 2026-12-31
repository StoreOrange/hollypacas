"""Shared validation for reviewed final settlements; never posts a payment."""
from decimal import Decimal
from .accounting_payroll import amount

REASONS={'DISMISSAL_UNJUSTIFIED','DISMISSAL_JUSTIFIED','RESIGNATION','MUTUAL_AGREEMENT','CONTRACT_END','OTHER'}


def money_input(value,label):
    value=Decimal(str(value))
    if not value.is_finite() or value<0 or value>Decimal('999999999999.99'):
        raise ValueError(label+': indica un importe finito, no negativo y dentro del límite monetario')
    if value!=value.quantize(Decimal('.01')):raise ValueError(label+': usa como máximo dos decimales')
    return amount(value)


def profile(profile,cutoff):
    employee=profile.employee
    if not profile.active or employee.status not in {'ACTIVE','INACTIVE'}:raise ValueError('El trabajador no tiene un perfil laboral activo')
    if not employee.branch_id or profile.currency!='NIO':raise ValueError('Revisa la sucursal y el salario en córdobas del trabajador')
    if money_input(profile.monthly_salary,'Salario')<=0:raise ValueError('El salario debe ser mayor que cero')
    start=profile.contract_start or employee.hire_date
    if not start or cutoff<start:raise ValueError('Revisa la fecha de ingreso y la fecha de terminación')
    if profile.contract_start and employee.hire_date and profile.contract_start!=employee.hire_date:
        from sqlalchemy.orm import object_session
        from ..models.payroll import PayrollContractRenewal
        db = object_session(profile)
        if db and db.query(PayrollContractRenewal).filter_by(employee_id=profile.employee_id, new_start=profile.contract_start).first():
            return
        raise ValueError('La fecha del perfil laboral difiere de la ficha del empleado; corrígela antes de liquidar')


def additions(value,detail):
    value=money_input(value,'Otros ingresos')
    detail=(detail or '').strip()
    if len(detail)>300:raise ValueError('El concepto de otros ingresos admite hasta 300 caracteres')
    if value and not detail:raise ValueError('Indica el concepto de los otros ingresos especiales')
    return value,detail


def seniority(row,preview):
    # Sub-year service and unpaid fractions remain proportional; never restore paid tenure.
    return max(Decimal(0),preview['seniority_days']) if row.apply_seniority and preview['service_days']>0 else Decimal(0)
