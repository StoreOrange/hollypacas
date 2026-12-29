"""Explicit two-period draft authorized for Oded only, at the 2026-12-31 cutoff."""
from datetime import date
from decimal import Decimal
from types import SimpleNamespace
import unicodedata
from .payroll_benefits import money
from ..models.payroll import PayrollSettlement,PayrollVacationMovement,PayrollEmployeeDeduction
from ..models.payroll_bonus import PayrollBonusLine,PayrollBonusBatch

CUTOFF=date(2026,12,31)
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
        earned_bonus_days=values['bonus_days']
        # Explicit clarification: only one month's bonus remains in the C$17,000 period.
        recognized_bonus_days=Decimal(0)
        if start==date(2026,3,1):
            values['bonus_days']=Decimal('2.5')
            values['bonus_amount']=money(salary/30*values['bonus_days'])
            recognized_bonus_days=earned_bonus_days-values['bonus_days']
        if not include_seniority:values['seniority_days']=values['seniority_amount']=Decimal(0)
        result.append(dict(start=start,end=end,salary=salary,commercial_days=values['commercial_service_days'],
            **{key:values[key] for key in ['vacation_days','vacation_amount','bonus_days','bonus_amount','seniority_days','seniority_amount']},
            gross=money(values['vacation_amount']+values['bonus_amount']+values['seniority_amount']),
            bonus_recognized_days=recognized_bonus_days,bonus_recognized_amount=money(salary/30*recognized_bonus_days),
            bonus_note='Aguinaldo: 6 meses reconocidos; pendiente 1 mes (2.5 días).' if recognized_bonus_days else 'Aguinaldo completo del período; sin descuento del primer tramo.',
            usd_reference='US$ 500 quincenales' if start==date(2026,10,1) else None))
    return result


def calculate(db,employee,include_seniority,reason):
    if not matches(employee,CUTOFF):raise ValueError('El caso especial corresponde exclusivamente a Oded Alfonso Garcia Ortiz, al 31/12/2026.')
    # Explicit case allocation; never modify paid-through fields or posted bonus payments.
    if db.query(PayrollSettlement.id).filter(PayrollSettlement.employee_id==employee.id,PayrollSettlement.status=='PAID',PayrollSettlement.termination_date<=CUTOFF).first():
        raise ValueError('Hay una liquidación pagada para este período. Revisa el documento antes del borrador especial.')
    if db.query(PayrollVacationMovement.id).filter(PayrollVacationMovement.employee_id==employee.id,PayrollVacationMovement.status=='ACTIVE',PayrollVacationMovement.effective_date>=PERIODS[0][0],PayrollVacationMovement.effective_date<=CUTOFF).first():
        raise ValueError('Hay movimientos de vacaciones dentro del caso especial; se requiere conciliarlos antes de generar este ejemplar.')
    if db.query(PayrollEmployeeDeduction.id).filter(PayrollEmployeeDeduction.employee_id==employee.id,PayrollEmployeeDeduction.start_date<=CUTOFF).first():
        raise ValueError('Hay deudas registradas para este período; se requiere conciliación histórica antes de generar el ejemplar especial.')
    paid_bonus=db.query(PayrollBonusLine,PayrollBonusBatch).join(PayrollBonusBatch).filter(PayrollBonusLine.employee_id==employee.id,PayrollBonusBatch.status=='PAID',PayrollBonusLine.earned_from<=CUTOFF,PayrollBonusLine.earned_to>=PERIODS[0][0]).order_by(PayrollBonusBatch.payment_date,PayrollBonusBatch.id).all()
    if len(paid_bonus)>1:raise ValueError('Hay más de un aguinaldo pagado para el período; revisa su aplicación antes del ejemplar especial.')
    notes=['Primer tramo: solo 2.5 días de aguinaldo pendientes (1 mes), según indicación. Vacaciones e indemnización completas.', 'Segundo tramo: vacaciones, aguinaldo e indemnización completos. El reconocimiento del primer tramo no se descuenta de este.']
    for line,batch in paid_bonus:
        if not batch.payment_date:raise ValueError('Hay aguinaldo sin fecha de pago; revisa la conciliación antes del ejemplar especial.')
        if money(line.salary)!=PERIODS[0][2]:raise ValueError('Hay aguinaldo pagado con otra base salarial; revisa si corresponde al segundo tramo antes de considerarlo completo.')
        notes.append('Pago de aguinaldo del '+batch.payment_date.strftime('%d/%m/%Y')+' conservado en el sistema. No se descuenta otra vez del total consolidado.')
    parts=segments(include_seniority);gross=money(sum((p['gross'] for p in parts),Decimal(0)))
    total_days=sum(p['commercial_days'] for p in parts)
    result=dict(employee=employee,start=PERIODS[0][0],end=CUTOFF,salary=PERIODS[-1][2],daily=PERIODS[-1][2]/30,
        commercial_days=total_days,years=total_days//360,months=(total_days%360)//30,days=total_days%30,
        gross=gross,debt_total=Decimal(0),debt_applied=Decimal(0),debt_remaining=Decimal(0),reference_net=gross,payable=gross,
        reason=reason,include_seniority=include_seniority,vacation_paid_through=None,bonus_paid_through=None,seniority_paid_through=None,
        saved_draft=None,segments=parts,adjustments=[],special_case='oded_two_periods_2026',notes=notes)
    for key in ['vacation_days','vacation_amount','bonus_days','bonus_amount','seniority_days','seniority_amount']:result[key]=sum((p[key] for p in parts),Decimal(0))
    return result
