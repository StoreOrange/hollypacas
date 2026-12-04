"""Outstanding debt review and bounded application, separate from cash to pay."""
import json
from decimal import Decimal
from .accounting_payroll import amount
from ..models.payroll import PayrollEmployeeDeduction,PayrollSettlementDeduction


def calculate(db,employee_id,cutoff,gross,bonus,manual=0):
    from ..routers.payroll import _debt_paid
    manual=amount(manual)
    if not manual.is_finite() or manual<0:raise ValueError('La deducción manual debe ser un importe positivo o cero')
    budget=max(Decimal(0),amount(gross)-amount(bonus));items=[];total=Decimal(0)
    debts=db.query(PayrollEmployeeDeduction).filter(PayrollEmployeeDeduction.employee_id==employee_id,PayrollEmployeeDeduction.status.in_(['ACTIVE','PAUSED']),PayrollEmployeeDeduction.start_date<=cutoff).order_by(PayrollEmployeeDeduction.start_date,PayrollEmployeeDeduction.id).all()
    for debt in debts:
        paid,_=_debt_paid(db,debt.id);remaining=max(Decimal(0),amount(debt.original_amount)-paid)
        if not remaining:continue
        applied=min(remaining,budget);budget-=applied;total+=remaining
        items.append(dict(id=debt.id,description=debt.description,type=debt.deduction_type.name,pending=str(remaining),applied=str(applied),remaining=str(remaining-applied)))
    manual_applied=min(manual,budget)
    applied=sum((Decimal(r['applied']) for r in items),Decimal(0))+manual_applied
    return dict(version=1,debts=items,debt_total=str(total),manual_requested=str(manual),manual_applied=str(manual_applied),manual_unapplied=str(manual-manual_applied),requested=str(total+manual),applied=str(applied),remaining=str(total-sum((Decimal(r['applied']) for r in items),Decimal(0))),reference_net=str(amount(gross)-total-manual),payable=str(amount(gross)-applied))


def apply(db,row,manual=0):
    view=calculate(db,row.employee_id,row.termination_date,row.gross_amount,row.bonus_amount,manual)
    db.query(PayrollSettlementDeduction).filter_by(settlement_id=row.id).delete(synchronize_session=False)
    for item in view['debts']:
        if Decimal(item['applied']):db.add(PayrollSettlementDeduction(settlement_id=row.id,employee_deduction_id=item['id'],amount=Decimal(item['applied'])))
    row.deductions_amount=Decimal(view['applied']);row.net_amount=Decimal(view['payable'])
    row.debt_review_json=json.dumps(view,ensure_ascii=False)
    return view


def read(row):
    return json.loads(row.debt_review_json) if row.debt_review_json else None
