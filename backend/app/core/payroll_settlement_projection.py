"""Read-only employment-settlement projections using the operational benefit/debt engines."""
from decimal import Decimal
from ..models.payroll import PayrollEmployeeProfile,PayrollSettlement
from .payroll_calendar import commercial_days
from .payroll_settlement_validation import profile as validate_profile
from .payroll_settlement_debts import calculate as debt_calculate
from .payroll_benefits import balance,money


def calculate(db,employee,cutoff,include_seniority=True,reason='DISMISSAL_UNJUSTIFIED',linked=True):
    from ..routers.payroll import _benefit_preview
    from .payroll_settlement_validation import REASONS
    if reason not in REASONS:raise ValueError('Selecciona un motivo válido para el escenario.')
    if reason=='DISMISSAL_JUSTIFIED' and include_seniority:raise ValueError('Revisa el escenario: despido justificado con indemnización seleccionada.')
    from . import payroll_settlement_oded
    if linked and payroll_settlement_oded.matches(employee,cutoff):
        return payroll_settlement_oded.calculate(db,employee,include_seniority,reason)
    payroll_profile=db.query(PayrollEmployeeProfile).filter_by(employee_id=employee.id).first()
    if not payroll_profile:raise ValueError('El empleado no tiene perfil salarial.')
    validate_profile(payroll_profile,cutoff)
    from .payroll_contract_renewals import blocking_settlements
    paid=blocking_settlements(db,payroll_profile).filter(PayrollSettlement.status=='PAID').first()
    if paid:raise ValueError('Ya existe una liquidación pagada LIQ-'+str(paid.id).zfill(6)+'. Consulta el documento registrado.')
    # Match existing final-settlement calculations, without creating a settlement.
    values=_benefit_preview(payroll_profile,employee,cutoff)
    if linked:
        vacation=balance(db,payroll_profile,cutoff)
        values['vacation_days'],values['vacation_amount']=vacation['days'],vacation['amount']
    values['seniority_days']=max(Decimal(0),values['seniority_days']) if include_seniority else Decimal(0)
    salary=money(payroll_profile.monthly_salary)
    values['seniority_amount']=money(salary/30*values['seniority_days'])
    gross=money(values['vacation_amount']+values['bonus_amount']+values['seniority_amount'])
    debt=debt_calculate(db,employee.id,cutoff,gross,values['bonus_amount'])
    days=commercial_days(values['start'],cutoff)
    saved=db.query(PayrollSettlement.id).filter_by(employee_id=employee.id,status='DRAFT').order_by(PayrollSettlement.id.desc()).first()
    return dict(employee=employee,start=values['start'],end=cutoff,salary=salary,daily=salary/30,
        commercial_days=days,years=days//360,months=(days%360)//30,days=days%30,
        vacation_days=values['vacation_days'],vacation_amount=values['vacation_amount'],
        bonus_days=values['bonus_days'],bonus_amount=values['bonus_amount'],
        seniority_days=values['seniority_days'],seniority_amount=values['seniority_amount'],
        gross=gross,debt_total=Decimal(debt['debt_total']),debt_applied=Decimal(debt['applied']),
        debt_remaining=Decimal(debt['remaining']),reference_net=Decimal(debt['reference_net']),
        payable=Decimal(debt['payable']),reason=reason,include_seniority=include_seniority,
        vacation_paid_through=payroll_profile.vacation_paid_through,bonus_paid_through=payroll_profile.bonus_paid_through,
        seniority_paid_through=payroll_profile.seniority_paid_through,saved_draft=saved[0] if saved else None)
