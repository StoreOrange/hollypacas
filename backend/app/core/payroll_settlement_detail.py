"""Read-only calculation evidence and actual/projected settlement accounting."""
from datetime import timedelta
from decimal import Decimal as D
from sqlalchemy import or_
from .payroll_calendar import commercial_days
from .payroll_benefits import money,seniority_entitlement
from ..models.payroll import (PayrollEmployeeProfile,PayrollBenefitSetting,PayrollBenefitAccrual,
    PayrollAccountingSetting,PayrollSettlementDeduction,PayrollVacationMovement)
from ..models.payroll_bonus import PayrollBonusBatch,PayrollBonusLine
from ..models.sales import AccountingEntry,CuentaContable


def build(db,row,vacation_summary=None):
    start=row.termination_date-timedelta(days=row.service_days-1) if row.service_days else None
    end=row.termination_date;salary=D(row.salary_snapshot);daily=salary/30
    profile=db.query(PayrollEmployeeProfile).filter_by(employee_id=row.employee_id).first()
    paid=db.query(PayrollBonusLine,PayrollBonusBatch).join(PayrollBonusBatch).filter(
        PayrollBonusLine.employee_id==row.employee_id,PayrollBonusBatch.status=='PAID',
        PayrollBonusLine.earned_to<=end).order_by(PayrollBonusLine.earned_to).all()
    if row.paid_at:paid=[(line,batch) for line,batch in paid if batch.paid_at and batch.paid_at<=row.paid_at]
    covered=max((line.earned_to for line,batch in paid),default=None)
    if row.status=='DRAFT' and profile and profile.bonus_paid_through:
        covered=max(covered,profile.bonus_paid_through) if covered else profile.bonus_paid_through
    bonus_start=max(start,covered+timedelta(days=1)) if start and covered else start
    vac_start=start
    if not vacation_summary and row.status=='DRAFT' and profile and profile.vacation_paid_through:
        vac_start=max(start,profile.vacation_paid_through+timedelta(days=1)) if start else None
    def period(label,begin,amount,units,kind):
        days=commercial_days(begin,end)
        expected=money(daily*D(days)/12) if kind!='seniority' else money(daily*seniority_entitlement(start,end))
        matches=expected==money(amount)
        recognized=seniority_entitlement(start,end) if kind=='seniority' and matches else D(units)
        return dict(label=label,start=begin,end=end,days=days,amount=D(amount),units=recognized,matches=matches,kind=kind)
    vac_amount=vacation_summary['gross'] if vacation_summary else row.vacation_amount
    periods=[period('Vacaciones',vac_start,vac_amount,D(commercial_days(vac_start,end))/12,'vacation'),
             period('Aguinaldo de la liquidación',bonus_start,row.bonus_amount,row.bonus_days,'bonus'),
             period('Antigüedad',start,row.seniority_amount,row.seniority_days,'seniority')]
    entries=db.query(AccountingEntry).filter(or_(AccountingEntry.referencia==f'LIQ-PAY-{row.id}',AccountingEntry.referencia.like(f'CORR-LIQ-{row.id}-%'))).order_by(AccountingEntry.id).all()
    movement=db.query(PayrollVacationMovement).filter_by(settlement_id=row.id).first()
    if movement and movement.accounting_entry_id and all(e.id!=movement.accounting_entry_id for e in entries):
        entry=db.get(AccountingEntry,movement.accounting_entry_id)
        if entry:entries.insert(0,entry)
    def acct(ident):
        account=db.get(CuentaContable,ident) if ident else None
        return (account.codigo+' - '+account.nombre) if account else 'Cuenta pendiente de configurar'
    actual=[dict(number=e.numero,date=e.fecha,status=e.estado,description=e.descripcion,
        lines=[dict(account=acct(l.cuenta_id),detail=l.descripcion or '',debit=D(l.debe),credit=D(l.haber)) for l in e.lines],
        debit=D(e.total_debe),credit=D(e.total_haber)) for e in entries]
    projected=[];warnings=[]
    if row.status=='DRAFT':
        setting=db.get(PayrollBenefitSetting,1)
        if not setting or not setting.enabled:warnings.append('Vinculación contable de prestaciones no habilitada; configurar antes de pagar.')
        else:
            liabilities=[setting.vacation_payable_id,setting.bonus_payable_id,setting.seniority_payable_id]
            latest=db.query(PayrollBenefitAccrual).filter_by(employee_id=row.employee_id).order_by(PayrollBenefitAccrual.as_of.desc()).first()
            prior=[D(getattr(latest,key)) if latest else D(0) for key in ('vacation_amount','bonus_amount','seniority_amount')]
            for name,ident,value,old in zip(('Vacaciones','Aguinaldo','Antigüedad'),liabilities,
                    (row.vacation_amount,row.bonus_amount,row.seniority_amount),prior):
                value=D(value);diff=money(value-old)
                if diff:
                    projected.extend([dict(account=acct(setting.expense_id),detail='Ajuste de provisión - '+name,debit=max(D(0),diff),credit=max(D(0),-diff)),
                        dict(account=acct(ident),detail='Ajuste de provisión - '+name,debit=max(D(0),-diff),credit=max(D(0),diff))])
                if value:projected.append(dict(account=acct(ident),detail='Aplicación - '+name,debit=value,credit=D(0)))
            if row.other_additions:projected.append(dict(account=acct(setting.expense_id),detail='Otros ingresos autorizados',debit=D(row.other_additions),credit=D(0)))
            allocated=D(0)
            for line in db.query(PayrollSettlementDeduction).filter_by(settlement_id=row.id).all():
                allocated+=D(line.amount)
                projected.append(dict(account=acct(line.employee_deduction.deduction_type.accounting_account_id),detail='Deuda aplicada',debit=D(0),credit=D(line.amount)))
            manual=D(row.deductions_amount)-allocated
            if manual:
                config=db.get(PayrollAccountingSetting,1)
                projected.append(dict(account=acct(config.manual_deduction_id if config else None),detail='Deducción manual autorizada',debit=D(0),credit=manual))
            if row.net_amount:projected.append(dict(account='Caja / Bancos - por seleccionar',detail='Pago neto; depende de la forma de pago elegida',debit=D(0),credit=D(row.net_amount)))
            warnings.append('Proyección, no contabilizada. Incluye el ajuste frente a la última provisión disponible; puede variar al confirmar el pago. Caja o banco se define al pagar.')
    bonus_payments=[]
    for line,batch in paid:
        entry=db.get(AccountingEntry,batch.accounting_entry_id) if batch.accounting_entry_id else None
        bonus_payments.append(dict(start=line.earned_from,end=line.earned_to,amount=D(line.amount),date=batch.payment_date,entry=entry.numero if entry else 'Sin asiento vinculado'))
    return dict(start=start,end=end,commercial_days=commercial_days(start,end),salary=salary,daily=daily,
        periods=periods,bonus_payments=bonus_payments,actual=actual,projected=projected,warnings=warnings,
        vacation_summary=vacation_summary)
