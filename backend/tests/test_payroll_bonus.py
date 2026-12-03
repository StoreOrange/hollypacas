import json,unittest
from datetime import date
from decimal import Decimal
from uuid import uuid4
from unittest.mock import patch
from tests import test_payroll_benefits as fixtures
from app.core import payroll_bonus as service,payroll_benefits as benefits
from app.models.payroll_bonus import PayrollBonusBatch,PayrollBonusLine
from app.models.payroll import PayrollBenefitAccrual,PayrollSettlement

class BonusTests(unittest.TestCase):
 def setUp(self):
  self.case=fixtures.BenefitLedgerTests();self.case.setUp();self.db=self.case.db;self.p=self.case.profile;self.w=self.case.web
  self.clock=patch.object(self.w,'local_today',return_value=date(2026,12,3));self.clock.start();self.db.commit()
 def tearDown(self):self.clock.stop();self.case.tearDown()
 def draft(self,**choice):
  row=service.make_draft(self.db,2026,self.case.branch.id,{self.p.employee_id:dict(basis='FIXED',**choice)},uuid4().hex,'QA');self.db.commit();return row
 def pay(self,row,method='TRANSFERENCIA',journal=None,warehouse=None):return service.pay(self.db,row,'QA',method,journal or self.case.bank.id,warehouse)
 def test_full_annual_salary_and_current_hire_date(self):
  self.p.contract_start=self.p.employee.hire_date=date(2025,12,1);self.db.flush()
  value=service.calculate(self.db,self.p,2026)
  self.assertEqual(value['commercial_days'],360);self.assertEqual(value['amount'],30000)
 def test_proportional_and_31st_commercial(self):
  self.p.contract_start=self.p.employee.hire_date=date(2026,7,23)
  value=service.calculate(self.db,self.p,2026)
  self.assertEqual(value['commercial_days'],128);self.assertEqual(value['amount'],Decimal('10666.67'))
  self.assertEqual(service.commercial_days(date(2026,8,31),date(2026,11,30)),91)
 def test_leap_year_and_february_end(self):
  self.assertEqual(service.commercial_days(date(2024,2,1),date(2024,2,29)),30)
  self.assertEqual(service.commercial_days(date(2026,2,1),date(2026,2,28)),30)
  self.assertEqual(service.commercial_days(date(2026,2,28),date(2026,2,28)),1)
 def test_variable_uses_maximum_not_average(self):
  values=service.calculate(self.db,self.p,2026,'VARIABLE',['0','0','0','30000','35000','32000'],'Recibos salariales revisados')
  self.assertEqual(values['salary'],35000);self.assertEqual(values['amount'],8750)
 def test_variable_requires_evidence_and_six_valid_values(self):
  for months,reason in [([],''),(['100']*5,'Fuente válida'),(['100']*6,''),(['NaN']*6,'Fuente válida'),(['-1']*6,'Fuente válida')]:
   with self.subTest(months=months,reason=reason),self.assertRaises((ValueError,ArithmeticError)):service.calculate(self.db,self.p,2026,'VARIABLE',months,reason)
 def test_salary_at_cutoff_survives_december_raise(self):
  benefits.sync_profile(self.db,self.p,date(2026,11,30),'QA');self.db.commit()
  self.p.monthly_salary=33000
  self.assertEqual(service.calculate(self.db,self.p,2026)['salary'],30000)
 def test_conflicting_dates_are_not_guessed(self):
  self.p.employee.hire_date=date(2026,8,1)
  with self.assertRaisesRegex(ValueError,'difiere'):service.calculate(self.db,self.p,2026)
 def test_old_unpaid_cycles_require_reconciliation(self):
  self.p.contract_start=self.p.employee.hire_date=date(2024,1,1)
  with self.assertRaisesRegex(ValueError,'anteriores'):service.calculate(self.db,self.p,2026)
 def test_paid_through_blocks_double_pay(self):
  self.p.bonus_paid_through=date(2026,11,30)
  with self.assertRaisesRegex(ValueError,'cubierto'):service.calculate(self.db,self.p,2026)
 def test_partial_previous_payment_is_excluded(self):
  self.p.bonus_paid_through=date(2026,9,30)
  value=service.calculate(self.db,self.p,2026);self.assertEqual(value['commercial_days'],60);self.assertEqual(value['amount'],5000)
 def test_up_to_one_month_requires_eligibility_review(self):
  self.p.contract_start=self.p.employee.hire_date=date(2026,11,1)
  with self.assertRaisesRegex(ValueError,'un mes'):service.calculate(self.db,self.p,2026)
 def test_draft_is_read_only_for_ledger_and_idempotent(self):
  token=uuid4().hex;choices={self.p.employee_id:dict(basis='FIXED')}
  a=service.make_draft(self.db,2026,self.case.branch.id,choices,token,'QA');self.db.commit()
  b=service.make_draft(self.db,2026,self.case.branch.id,choices,token,'QA')
  self.assertEqual(a.id,b.id);self.assertEqual(self.db.query(self.w.AccountingEntry).count(),0)
  self.assertIsNone(self.p.bonus_paid_through)
 def test_duplicate_year_draft_is_blocked(self):
  self.draft()
  with self.assertRaisesRegex(ValueError,'incluido'):self.draft()
 def test_wrong_branch_is_blocked(self):
  with self.assertRaisesRegex(ValueError,'sucursal'):service.make_draft(self.db,2026,self.case.branch.id+1,{self.p.employee_id:dict(basis='FIXED')},uuid4().hex,'QA')
 def test_future_cycle_cannot_generate_final_payroll(self):
  with patch.object(self.w,'local_today',return_value=date(2026,10,30)):
   with self.assertRaisesRegex(ValueError,'30 de noviembre'):self.draft()
 def test_bank_payment_balanced_no_double_expense_and_keeps_december(self):
  before=benefits.sync_profile(self.db,self.p,date(2026,12,3),'QA');self.db.commit();vac=before.vacation_amount;sen=before.seniority_amount
  row=self.draft();self.pay(row);self.db.commit();entry=self.db.get(self.w.AccountingEntry,row.accounting_entry_id)
  self.assertEqual(entry.total_debe,entry.total_haber);self.assertEqual(row.total_amount,7500);self.assertEqual(row.status,'PAID');self.assertEqual(self.p.bonus_paid_through,date(2026,11,30))
  self.assertEqual(before.bonus_amount,Decimal('241.94'));self.assertEqual(before.vacation_amount,vac);self.assertEqual(before.seniority_amount,sen)
  self.assertFalse(any(line.cuenta_id==self.case.accounts[1].id for line in entry.lines))
  count=self.db.query(self.w.AccountingEntry).count();self.pay(row);self.db.commit();self.assertEqual(self.db.query(self.w.AccountingEntry).count(),count)
  with patch.object(self.w,'local_today',return_value=date(2026,12,4)):benefits.sync_profile(self.db,self.p,date(2026,12,4),'QA')
  self.db.flush();latest=self.db.query(PayrollBenefitAccrual).filter_by(as_of=date(2026,12,4)).one();self.assertEqual(latest.bonus_amount,Decimal('322.58'))
 def test_salary_or_date_changed_invalidates_draft(self):
  row=self.draft();self.p.monthly_salary=31000;self.db.commit()
  with self.assertRaisesRegex(ValueError,'cambió'):self.pay(row)
  self.db.rollback();self.assertEqual(row.status,'DRAFT');self.assertIsNone(self.p.bonus_paid_through)
 def test_payment_adjusts_legal_day_difference_without_changing_other_benefits(self):
  self.p.contract_start=self.p.employee.hire_date=date(2026,7,23);self.db.commit();prior=benefits.sync_profile(self.db,self.p,date(2026,12,3),'QA');self.db.commit();vac=prior.vacation_amount
  row=self.draft();self.pay(row);self.db.commit();entry=self.db.get(self.w.AccountingEntry,row.accounting_entry_id)
  self.assertEqual(entry.total_debe,entry.total_haber);self.assertEqual(prior.vacation_amount,vac);self.assertEqual(prior.bonus_amount,Decimal('241.94'))
  self.assertTrue(any(line.cuenta_id==self.case.accounts[1].id for line in entry.lines))
 def test_modified_snapshot_amount_is_rejected_even_if_total_matches(self):
  row=self.draft();row.lines[0].amount+=100;row.total_amount+=100;self.db.commit()
  with self.assertRaisesRegex(ValueError,'cambió'):self.pay(row)
  self.db.rollback();self.assertEqual(row.status,'DRAFT')
 def test_pending_final_settlement_blocks_bonus(self):
  self.db.add(PayrollSettlement(employee_id=self.p.employee_id,branch_id=self.case.branch.id,termination_date=date(2026,12,3),reason_code='RENUNCIA',reason_detail='Prueba',salary_snapshot=30000,gross_amount=10000,net_amount=10000,status='DRAFT'));self.db.commit()
  with self.assertRaisesRegex(ValueError,'liquidación'):self.draft()
 def test_cash_payment_integrates_receipt_and_box_once(self):
  warehouse=self.w.Bodega(code='CAJA',name='Caja prueba',branch_id=self.case.branch.id,activo=True);self.db.add(warehouse)
  journal=self.w.AccountingJournal(code='CASH',name='Caja',kind='CASH',branch_id=self.case.branch.id,voucher_type_id=self.case.bank.voucher_type_id,main_account_id=self.case.accounts[6].id,active=True);self.db.add(journal);self.db.commit()
  row=self.draft();self.pay(row,'EFECTIVO',journal.id,warehouse);self.db.commit()
  receipt=self.db.get(self.w.ReciboCaja,row.cash_receipt_id);box=self.db.query(self.w.CajaDiaria).one()
  self.assertEqual(receipt.monto_cs,row.total_amount);self.assertEqual(box.saldo_cs,-row.total_amount)
  count=self.db.query(self.w.ReciboCaja).count();self.pay(row,'EFECTIVO',journal.id,warehouse);self.db.commit();self.assertEqual(self.db.query(self.w.ReciboCaja).count(),count)
 def test_failed_cash_transaction_rolls_back_entire_payment(self):
  warehouse=self.w.Bodega(code='CAJA',name='Caja',branch_id=self.case.branch.id,activo=True);self.db.add(warehouse);self.db.flush()
  journal=self.w.AccountingJournal(code='CASH',name='Caja',kind='CASH',branch_id=self.case.branch.id,voucher_type_id=self.case.bank.voucher_type_id,main_account_id=self.case.accounts[6].id,active=True);self.db.add(journal);self.db.commit()
  row=self.draft();before=self.db.query(self.w.AccountingEntry).count()
  with self.assertRaisesRegex(ValueError,'bodega'):self.pay(row,'EFECTIVO',journal.id,None)
  self.db.rollback();self.assertEqual(row.status,'DRAFT');self.assertIsNone(self.p.bonus_paid_through);self.assertEqual(self.db.query(self.w.AccountingEntry).count(),before)

if __name__=='__main__':unittest.main()
