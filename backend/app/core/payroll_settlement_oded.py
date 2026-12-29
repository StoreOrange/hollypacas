"""Explicit historical draft authorized for Oded only, at the 2026-10-31 cutoff."""
from datetime import date
from decimal import Decimal
from types import SimpleNamespace
import unicodedata
from .payroll_benefits import money
from ..models.payroll import PayrollSettlement,PayrollVacationMovement,PayrollEmployeeDeduction
from ..models.payroll_bonus import PayrollBonusLine,PayrollBonusBatch

CUTOFF=date(2026,10,31)
EMPLOYEE_ID=1
EMPLOYEE_CODE='EMP-00001'
FULL_NAME='oded alfonso garcia ortiz'
PERIODS=((date(2026,3,1),date(2026,9,30),Decimal('17000.00')),(date(2026,10,1),CUTOFF,Decimal('37000.00')))


def matches(employee,cutoff):
    name=' '.join(''.join(c for c in unicodedata.normalize('NFKD',employee.full_name or '') if not unicodedata.combining(c)).lower().split())
    return cutoff==CUTOFF and employee.id==EMPLOYEE_ID and employee.employee_code==EMPLOYEE_CODE and name==FULL_NAME

def segments(include_seniority):
    from ..routers.payroll import _benefit_preview
    result=[]
    for start,end,salary in PERIODS:
        profile=SimpleNamespace(contract_start=start,monthly_salary=salary,vacation_paid_through=None,bonus_paid_through=None,seniority_paid_through=None)
        values=_benefit_preview(profile,SimpleNamespace(hire_date=start),end)
        if not include_seniority:values['seniority_days']=values['seniority_amount']=Decimal(0)
        result.append(dict(start=start,end=end,salary=salary,commercial_days=values['commercial_service_days'],
            **{key:values[key] for key in ['vacation_days','vacation_amount','bonus_days','bonus_amount','seniority_days','seniority_amount']},
            gross=money(values['vacation_amount']+values['bonus_amount']+values['seniority_amount']),
            usd_reference='US$ 500 quincenales' if start==date(2026,10,1) else None))
    return result


def calculate(db,employee,include_seniority,reason):
    if not matches(employee,CUTOFF):raise ValueError('El caso especial corresponde exclusivamente a Oded Alfonso Garcia Ortiz, al 31/10/2026.')
    # Historical snapshot: never consult paid-through fields that include later payments.
    if db.query(PayrollSettlement.id).filter(PayrollSettlement.employee_id==employee.id,PayrollSettlement.status=='PAID',PayrollSettlement.termination_date<=CUTOFF).first():
        raise ValueError('Hay una liquidación pagada para este período. Revisa el documento antes del borrador especial.')
    if db.query(PayrollVacationMovement.id).filter(PayrollVacationMovement.employee_id==employee.id,PayrollVacationMovement.status=='ACTIVE',PayrollVacationMovement.effective_date>=PERIODS[0][0],PayrollVacationMovement.effective_date<=CUTOFF).first():
        raise ValueError('Hay movimientos de vacaciones dentro del caso especial; se requiere conciliarlos antes de generar este ejemplar.')
    if db.query(PayrollEmployeeDeduction.id).filter(PayrollEmployeeDeduction.employee_id==employee.id,PayrollEmployeeDeduction.start_date<=CUTOFF).first():
        raise ValueError('Hay deudas registradas para este período; se requiere conciliación histórica antes de generar el ejemplar especial.')
    paid_bonus=db.query(PayrollBonusLine,PayrollBonusBatch).join(PayrollBonusBatch).filter(PayrollBonusLine.employee_id==employee.id,PayrollBonusBatch.status=='PAID',PayrollBonusLine.earned_from<=CUTOFF,PayrollBonusLine.earned_to>=PERIODS[0][0]).order_by(PayrollBonusBatch.payment_date,PayrollBonusBatch.id).all()
    notes=['Cálculo histórico al 31/10/2026. No representa el saldo pendiente actual.']
    for line,batch in paid_bonus:
        if not batch.payment_date or batch.payment_date<=CUTOFF:raise ValueError('Hay aguinaldo pagado al corte o sin fecha de pago; revisa la conciliación antes del ejemplar especial.')
        notes.append('Aguinaldo posterior registrado: C$ '+format(line.amount,',.2f')+' el '+batch.payment_date.strftime('%d/%m/%Y')+'. No se resta de este cálculo histórico; debe reconocerse para determinar un saldo actual.')
    parts=segments(include_seniority);gross=money(sum((p['gross'] for p in parts),Decimal(0)))
    result=dict(employee=employee,start=PERIODS[0][0],end=CUTOFF,salary=PERIODS[-1][2],daily=PERIODS[-1][2]/30,
        commercial_days=sum(p['commercial_days'] for p in parts),years=0,months=8,days=0,
        gross=gross,debt_total=Decimal(0),debt_applied=Decimal(0),debt_remaining=Decimal(0),reference_net=gross,payable=gross,
        reason=reason,include_seniority=include_seniority,vacation_paid_through=None,bonus_paid_through=None,seniority_paid_through=None,
        saved_draft=None,segments=parts,adjustments=[],special_case='oded_two_periods_2026',notes=notes)
    for key in ['vacation_days','vacation_amount','bonus_days','bonus_amount','seniority_days','seniority_amount']:result[key]=sum((p[key] for p in parts),Decimal(0))
    return result
