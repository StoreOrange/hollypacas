"""Reviewed Holl renewal batch. Default: validate and roll back; --apply commits once."""
import argparse
import json
import os
from datetime import date, datetime
from pathlib import Path
from sqlalchemy import text
from app.config import get_active_company_key
from app.database import get_engine, get_session_local
from app.core import accounting_payroll as ledger
from app.core.payroll_contract_renewals import renew
from app.models.payroll import (PayrollContractRenewal, PayrollEmployeeProfile, PayrollSettlement,
    PayrollPeriod, PayrollEmployeeDeduction, PayrollCalculationDeduction, PayrollDeductionOverride,
    PayrollSettlementDeduction, PayrollCalculation)
from app.routers.payroll import _debt_paid, _calculate_period_records

parser=argparse.ArgumentParser();parser.add_argument('--apply',action='store_true');args=parser.parse_args()
assert get_active_company_key()=='hollywood_pacas', 'Esta operación es exclusivamente Hollpacas'
engine=get_engine();engine.echo=False
PayrollContractRenewal.__table__.create(engine,checkfirst=True)
db=get_session_local()()
try:
 ledger.lock(db)
 ids={3,4,6,7,8,9,10,11,12,13}
 profiles=db.query(PayrollEmployeeProfile).filter(PayrollEmployeeProfile.employee_id.in_(ids)).order_by(PayrollEmployeeProfile.employee_id).with_for_update().all()
 assert len(profiles)==10
 assert db.query(PayrollContractRenewal).filter(PayrollContractRenewal.employee_id.in_(ids)).count()==0, 'Lote ya aplicado; no repetir'
 period=db.query(PayrollPeriod).filter_by(id=15).with_for_update().one()
 assert (period.branch_id,period.date_from,period.date_to,period.status)==(1,date(2026,12,16),date(2026,12,31),'DRAFT')
 queries={
  'employees':'SELECT * FROM hr_employees',
  'profiles':'SELECT * FROM payroll_employee_profiles',
  'settlements':'SELECT * FROM payroll_settlements',
  'debts':'SELECT * FROM payroll_employee_deductions',
  'settlement_deductions':'SELECT * FROM payroll_settlement_deductions',
  'periods':'SELECT * FROM payroll_periods',
  'calculations':'SELECT * FROM payroll_calculations',
  'calculation_deductions':'SELECT * FROM payroll_calculation_deductions',
  'overrides':'SELECT * FROM payroll_deduction_overrides'}
 before={name:[dict(r) for r in db.execute(text(q)).mappings()] for name,q in queries.items()}
 counts={table:db.execute(text('SELECT count(*) FROM '+table)).scalar_one() for table in ('accounting_entries','recibos_caja','payroll_payments','payroll_settlements')}
 old_calcs={r['employee_id']:r for r in before['calculations'] if r['period_id']==15}
 assert set(old_calcs)==ids
 gricelda=db.get(PayrollEmployeeDeduction,15)
 assert gricelda.employee_id==11 and gricelda.original_amount==2466 and gricelda.start_date==date(2027,4,15)
 assert _debt_paid(db,15)==(0,0)
 assert not db.query(PayrollEmployeeDeduction).filter_by(depends_on_id=15).first()
 assert not db.query(PayrollSettlementDeduction).filter_by(employee_deduction_id=15).first()
 assert not db.query(PayrollCalculationDeduction).filter_by(employee_deduction_id=15).first()
 assert not db.query(PayrollDeductionOverride).filter_by(employee_deduction_id=15).first()
 edwin=db.get(PayrollEmployeeDeduction,17)
 assert edwin.employee_id==13 and edwin.original_amount==2466 and edwin.start_date==date(2027,1,31)
 assert edwin.status=='ACTIVE' and _debt_paid(db,17)==(0,0)
 if args.apply:
  target=Path('deploy-backups/contract-renewal-20261231');target.mkdir(parents=True,exist_ok=True)
  name=target/('before-'+datetime.utcnow().strftime('%Y%m%dT%H%M%S%f')+'.json')
  fd=os.open(str(name),os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
  with os.fdopen(fd,'w') as f:json.dump(before,f,default=str,ensure_ascii=False,indent=2)
 db.delete(gricelda);db.flush()
 for profile in profiles:
  row=db.query(PayrollSettlement).filter_by(employee_id=profile.employee_id,status='PAID',termination_date=date(2026,12,31)).one()
  assert row.reason_code=='CONTRACT_END' and row.branch_id==1
  renew(db,profile,row,date(2027,1,1),'Solicitud expresa del usuario 31/12/2026',
        'Renovación de contrato desde 01/01/2027. Conservar planilla salarial diciembre y liquidación pagada. Retirar deuda futura #15 de Gricelda; conservar #17 de Edwin desde 31/01/2027.')
 count,error=_calculate_period_records(db,period,commit=False)
 assert (count,error)==(10,None)
 results=[]
 for calc in db.query(PayrollCalculation).filter_by(period_id=15).all():
  old=old_calcs[calc.employee_id]
  assert calc.base_pay==old['base_pay'] and calc.days_worked==old['days_worked']
  assert calc.monthly_salary==old['monthly_salary']
  assert not calc.deduction_lines, 'No se permiten recobros de deudas liquidadas en diciembre'
  results.append(dict(employee=calc.employee_id,base=str(calc.base_pay),debt_deductions=0,net=str(calc.net_pay)))
 for table,n in counts.items():assert db.execute(text('SELECT count(*) FROM '+table)).scalar_one()==n
 after_settlements=[dict(r) for r in db.execute(text(queries['settlements'])).mappings()]
 assert sorted(after_settlements,key=lambda r:r['id'])==sorted(before['settlements'],key=lambda r:r['id'])
 assert period.status=='DRAFT' and period.accounting_entry_id is None
 assert edwin.start_date==date(2027,1,31) and edwin.status=='ACTIVE'
 print(json.dumps(dict(mode='APPLY' if args.apply else 'DRY_RUN',employees=count,new_start='2027-01-01',deleted_debt=15,preserved_debt=17,december=results),ensure_ascii=False))
 if args.apply:db.commit();print('COMMIT confirmado. Historial pagado intacto; planilla en borrador.')
 else:db.rollback();print('Validación completada; cambios revertidos (simulación).')
except Exception:
 db.rollback();raise
finally:db.close()
