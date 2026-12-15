"""Debt-heavy settlements generate without fictitious payments or forgiven debt."""
import unittest
from datetime import date
from decimal import Decimal
from unittest.mock import patch
from starlette.requests import Request
from tests import test_payroll_start_date as fixtures
from app.core import payroll_settlement_debts as service,payroll_benefits as benefits
from app.routers import payroll
from app.models.payroll import PayrollEmployeeDeduction,PayrollDeductionType,PayrollSettlement,PayrollSettlementDeduction
from app.models.sales import ReciboCaja
from app.models.inventory import Bodega

class SettlementDebtTests(unittest.TestCase):
 def setUp(self):
  self.case=fixtures.StartDateTests();self.case.setUp();self.db=self.case.db;self.profile=self.case.profile
  self.kind=PayrollDeductionType(code='LOANQA',name='Préstamo QA',accounting_account_id=self.case.fixture.accounts[6].id,active=True)
  self.db.add(self.kind);self.db.flush()
 def tearDown(self):self.case.tearDown()
 def debt(self,total=100000,installment=100):
  row=PayrollEmployeeDeduction(employee_id=self.profile.employee_id,deduction_type_id=self.kind.id,description='Préstamo pendiente QA',original_amount=total,installment_amount=installment,installment_count=10,start_date=date(2026,9,1),status='ACTIVE');self.db.add(row);self.db.flush();return row
 def create(self,apply_seniority=None):
  req=Request({'type':'http','method':'POST','path':'/payroll/settlements','query_string':b'','headers':[]})
  with patch.object(payroll,'_browser_admin',return_value=self.case.user):
   result=payroll.create_settlement(req,employee_id=self.profile.employee_id,termination_date=self.case.today,reason_code='RESIGNATION',reason_detail='Terminación QA revisada',apply_seniority=apply_seniority,other_additions=Decimal(0),manual_deductions=Decimal(0),db=self.db)
  self.assertIn('ok=',result.headers['location']);return self.db.query(PayrollSettlement).one()
 def test_full_debt_without_enabled_setting_generates_negative_reference(self):
  debt=self.debt();row=self.create();review=service.read(row)
  self.assertEqual(Decimal(review['debt_total']),100000)
  self.assertLess(Decimal(review['reference_net']),0)
  self.assertEqual(row.net_amount,row.bonus_amount)
  self.assertGreater(Decimal(review['remaining']),0)
  self.assertEqual(payroll._debt_paid(self.db,debt.id)[0],0)
  self.assertGreater(row.deductions_amount,debt.installment_amount)
 def test_paid_applications_are_subtracted_not_draft_or_void(self):
  debt=self.debt(1000)
  for status in ['PAID','DRAFT','VOID']:
   row=PayrollSettlement(employee_id=self.profile.employee_id,branch_id=self.profile.employee.branch_id,termination_date=self.case.today,reason_code='OTHER',reason_detail='QA',salary_snapshot=30000,gross_amount=1000,net_amount=900,status=status)
   self.db.add(row);self.db.flush();self.db.add(PayrollSettlementDeduction(settlement_id=row.id,employee_deduction_id=debt.id,amount=100));self.db.flush()
  view=service.calculate(self.db,self.profile.employee_id,self.case.today,5000,1000)
  self.assertEqual(Decimal(view['debt_total']),900)
 def test_manual_excess_kept_separate_and_unapplied(self):
  view=service.calculate(self.db,self.profile.employee_id,self.case.today,1000,300,manual=2000)
  self.assertEqual(Decimal(view['manual_applied']),700);self.assertEqual(Decimal(view['manual_unapplied']),1300)
  self.assertEqual(Decimal(view['payable']),300);self.assertEqual(Decimal(view['reference_net']),-1000)
 def test_refresh_is_idempotent_and_does_not_mark_debt_paid(self):
  debt=self.debt();row=self.create();initial=row.deductions_amount
  for _ in range(2):service.apply(self.db,row);self.db.flush()
  self.assertEqual(self.db.query(PayrollSettlementDeduction).filter_by(settlement_id=row.id).count(),1)
  self.assertEqual(row.deductions_amount,initial);self.assertEqual(payroll._debt_paid(self.db,debt.id)[0],0)
 def test_bank_payment_balances_entry_and_only_applied_debt_is_paid(self):
  debt=self.debt();row=self.create()
  move=benefits.pay_settlement(self.db,row,self.profile,'QA','TRANSFERENCIA',self.case.fixture.bank.id,None)
  row.status='PAID';self.db.flush()
  entry=self.db.get(self.case.fixture.web.AccountingEntry,move.accounting_entry_id)
  self.assertEqual(entry.total_debe,entry.total_haber)
  self.assertTrue(all(line.debe>=0 and line.haber>=0 for line in entry.lines))
  self.assertEqual(payroll._debt_paid(self.db,debt.id)[0],row.deductions_amount)
  self.assertLess(row.deductions_amount,debt.original_amount)
 def test_zero_payment_needs_no_journal_or_warehouse(self):
  self.profile.bonus_paid_through=self.case.today
  self.debt();row=self.create();self.db.flush()
  self.assertEqual(row.net_amount,0)
  move=benefits.pay_settlement(self.db,row,self.profile,'QA','EFECTIVO',0,None)
  self.assertIsNone(move.cash_receipt_id)
  self.assertEqual(self.db.query(ReciboCaja).count(),0)
 def test_cash_uses_unique_active_branch_box(self):
  self.debt();row=self.create();box=Bodega(code='QA',name='Caja sucursal QA',branch_id=row.branch_id,activo=True);self.db.add(box)
  journal=self.case.fixture.web.AccountingJournal(code='CASHQA',name='Caja QA',kind='CASH',branch_id=row.branch_id,voucher_type_id=self.case.fixture.bank.voucher_type_id,main_account_id=self.case.fixture.accounts[6].id,active=True);self.db.add(journal);self.db.flush()
  move=benefits.pay_settlement(self.db,row,self.profile,'QA','EFECTIVO',0,None)
  self.assertIsNotNone(move.cash_receipt_id)
  self.assertEqual(self.db.get(ReciboCaja,move.cash_receipt_id).bodega_id,box.id)
 def test_ambiguous_cash_box_requires_choice_and_no_receipt(self):
  self.debt();row=self.create()
  for i in range(2):self.db.add(Bodega(code=f'QA{i}',name=f'Caja QA{i}',branch_id=row.branch_id,activo=True))
  journal=self.case.fixture.web.AccountingJournal(code='CASHQA',name='Caja QA',kind='CASH',branch_id=row.branch_id,voucher_type_id=self.case.fixture.bank.voucher_type_id,main_account_id=self.case.fixture.accounts[6].id,active=True);self.db.add(journal);self.db.flush()
  with self.assertRaisesRegex(ValueError,'Selecciona la caja'):benefits.pay_settlement(self.db,row,self.profile,'QA','EFECTIVO',0,None)
  self.assertEqual(self.db.query(ReciboCaja).count(),0)
 def test_http_refresh_updates_existing_draft_full_balance(self):
  self.debt();row=self.create();row.debt_review_json=None;row.deductions_amount=100;self.db.commit()
  self.case.client.app.include_router(payroll.router)
  with patch.object(payroll,'_browser_admin',return_value=self.case.user):
   response=self.case.client.post(f'/payroll/settlements/{row.id}/refresh-debts',follow_redirects=False)
  self.assertEqual(response.status_code,303);self.assertIn('ok=',response.headers['location'])
  self.assertEqual(Decimal(service.read(row)['debt_total']),100000)
  self.assertEqual(row.net_amount,row.bonus_amount)
 def test_http_bank_payment_without_warehouse_and_blank_journal_auto(self):
  self.debt();row=self.create();self.case.client.app.include_router(payroll.router)
  with patch.object(payroll,'_browser_admin',return_value=self.case.user):
   response=self.case.client.post(f'/payroll/settlements/{row.id}/pay',data={'payment_method':'TRANSFERENCIA','journal_id':'','cash_bodega_id':''},follow_redirects=False)
  self.assertEqual(response.status_code,303);self.assertIn('ok=',response.headers['location'])
  self.assertEqual(row.status,'PAID');self.assertEqual(self.db.query(ReciboCaja).count(),0)
 def test_changed_debt_requires_refresh_before_payment(self):
  debt=self.debt();row=self.create();debt.original_amount+=100;self.db.flush()
  with self.assertRaisesRegex(ValueError,'Recalcular'):benefits.pay_settlement(self.db,row,self.profile,'QA','TRANSFERENCIA',self.case.fixture.bank.id,None)
  self.assertEqual(row.status,'DRAFT')
 def test_render_shows_negative_reference_and_real_box_name(self):
  self.debt();row=self.create();self.db.add(Bodega(code='BOXQA',name='Caja real QA',branch_id=row.branch_id,activo=True));self.db.commit()
  req=Request({'type':'http','method':'GET','path':'/payroll/settlements','query_string':b'','headers':[],'app':self.case.client.app})
  req.state.branding={'company_key':'hollywood_pacas'}
  with patch.object(payroll,'_browser_admin',return_value=self.case.user):
   response=payroll.payroll_settlements(req,branch_id=str(row.branch_id),as_of=self.case.today.isoformat(),db=self.db)
  html=response.body.decode();self.assertIn('Caja real QA',html);self.assertIn('TOTAL A PAGAR',html);self.assertIn('Deuda consolidada:',html);self.assertNotIn('Saldo de referencia:',html);self.assertIn('Pendiente:',html);self.assertIn('Recalcular y actualizar deudas',html)
 def test_paused_debt_remains_part_of_final_balance(self):
  debt=self.debt(2500);debt.status='PAUSED';self.db.flush();row=self.create()
  self.assertEqual(Decimal(service.read(row)['debt_total']),2500)
 def test_other_income_is_included_in_gross_and_balanced_payment(self):
  row=self.create();before=row.gross_amount;self.case.client.app.include_router(payroll.router)
  with patch.object(payroll,'_browser_admin',return_value=self.case.user):
   response=self.case.client.post(f'/payroll/settlements/{row.id}/refresh-debts',data={'other_additions':'1250.50','other_additions_detail':'Reconocimiento especial autorizado'},follow_redirects=False)
  self.assertIn('ok=',response.headers['location']);self.assertEqual(row.gross_amount,before+Decimal('1250.50'))
  self.assertEqual(row.other_additions_detail,'Reconocimiento especial autorizado')
  move=benefits.pay_settlement(self.db,row,self.profile,'QA','TRANSFERENCIA',self.case.fixture.bank.id,None)
  entry=self.db.get(self.case.fixture.web.AccountingEntry,move.accounting_entry_id)
  self.assertEqual(entry.total_debe,entry.total_haber)
 def test_other_income_requires_concept_and_two_decimals(self):
  from app.core import payroll_settlement_validation as validation
  for amount,detail in [('10',''),('-1','Caso'),('NaN','Caso'),('Infinity','Caso'),('2.001','Caso')]:
   with self.subTest(amount=amount),self.assertRaises(ValueError):validation.additions(amount,detail)
 def test_paid_bonus_change_invalidates_stale_draft(self):
  row=self.create();self.profile.bonus_paid_through=self.case.today
  with self.assertRaisesRegex(ValueError,'prestaciones cambiaron'):benefits.pay_settlement(self.db,row,self.profile,'QA','TRANSFERENCIA',self.case.fixture.bank.id,None)
  self.assertEqual(row.status,'DRAFT')
 def test_inactive_employee_with_active_profile_can_be_settled(self):
  self.profile.employee.status='INACTIVE';row=self.create();self.assertEqual(row.status,'DRAFT')
 def test_hire_date_conflict_is_not_silently_paid(self):
  from app.core import payroll_settlement_validation as validation
  self.profile.employee.hire_date=date(2026,8,31)
  with self.assertRaisesRegex(ValueError,'difiere'):validation.profile(self.profile,self.case.today)
 def test_ariel_subyear_seniority_is_not_rounded_up_to_month(self):
  from app.core import payroll_settlement_validation as validation
  from types import SimpleNamespace
  self.profile.contract_start=self.profile.employee.hire_date=date(2026,9,8)
  self.profile.monthly_salary=Decimal(10000)
  preview=payroll._benefit_preview(self.profile,self.profile.employee,date(2026,12,15))
  days=validation.seniority(SimpleNamespace(apply_seniority=True),preview)
  self.assertEqual(days,Decimal(98)/360*30)
  self.assertEqual(benefits.money(self.profile.monthly_salary/30*days),Decimal('2722.22'))
  self.db.commit()
  row=self.create(apply_seniority="on")
  self.assertGreater(row.seniority_days,0)
  self.assertLess(row.seniority_days,30)
 def test_paid_seniority_fraction_is_not_restored_to_thirty_days(self):
  from app.core import payroll_settlement_validation as validation
  from types import SimpleNamespace
  self.assertEqual(validation.seniority(SimpleNamespace(apply_seniority=True),{'service_days':1000,'seniority_days':Decimal(20)}),20)
  self.assertEqual(validation.seniority(SimpleNamespace(apply_seniority=False),{'service_days':1000,'seniority_days':Decimal(20)}),0)
 def test_exact_anniversaries_and_leap_year_do_not_inflate_seniority(self):
  self.assertEqual(benefits.seniority_entitlement(date(2022,12,5),date(2026,12,4)),110)
  self.assertEqual(benefits.seniority_entitlement(date(2023,3,1),date(2024,2,29)),30)
  self.assertEqual(benefits.seniority_entitlement(date(2010,1,1),date(2026,12,4)),150)
 def test_paid_seniority_keeps_the_original_tenure_tier(self):
  self.profile.contract_start=self.profile.employee.hire_date=date(2022,12,5)
  self.profile.seniority_paid_through=date(2025,12,4)
  preview=payroll._benefit_preview(self.profile,self.profile.employee,date(2026,12,4))
  self.assertEqual(preview['seniority_days'],20)
 def test_closed_payroll_history_keeps_terminated_employee(self):
  from app.models.payroll import PayrollPeriod,PayrollCalculation
  period=PayrollPeriod(branch_id=self.profile.employee.branch_id,code='HIST-QA',date_from=date(2026,9,1),date_to=date(2026,9,15),pay_date=date(2026,9,15),status='CLOSED');self.db.add(period);self.db.flush()
  calc=PayrollCalculation(period_id=period.id,employee_id=self.profile.employee_id,monthly_salary=30000,base_pay=15000,gross_pay=15000,net_pay=15000);self.db.add(calc);self.profile.employee.status='TERMINATED';self.db.commit()
  request=Request({'type':'http','method':'GET','path':'/payroll/reports','query_string':b'','headers':[],'app':self.case.client.app});request.state.branding={'company_key':'hollywood_pacas'}
  with patch.object(payroll,'_browser_admin',return_value=self.case.user):
   response=payroll.payroll_period_html(period.id,request,db=self.db)
  self.assertEqual([r.employee_id for rows in response.context['area_groups'].values() for r in rows],[self.profile.employee_id])
 def test_duplicate_payment_does_not_create_second_entry(self):
  row=self.create();self.case.client.app.include_router(payroll.router)
  with patch.object(payroll,'_browser_admin',return_value=self.case.user):
   first=self.case.client.post(f'/payroll/settlements/{row.id}/pay',data={'payment_method':'TRANSFERENCIA','journal_id':str(self.case.fixture.bank.id)},follow_redirects=False)
   count=self.db.query(self.case.fixture.web.AccountingEntry).count()
   second=self.case.client.post(f'/payroll/settlements/{row.id}/pay',data={'payment_method':'TRANSFERENCIA','journal_id':str(self.case.fixture.bank.id)},follow_redirects=False)
  self.assertIn('ok=',first.headers['location']);self.assertIn('error=',second.headers['location'])
  self.assertEqual(self.db.query(self.case.fixture.web.AccountingEntry).count(),count)
 def test_void_cannot_change_paid_settlement(self):
  row=self.create();row.status='PAID';self.db.commit();self.case.client.app.include_router(payroll.router)
  with patch.object(payroll,'_browser_admin',return_value=self.case.user):
   response=self.case.client.post(f'/payroll/settlements/{row.id}/void',data={'reason':'Revisión QA'},follow_redirects=False)
  self.assertIn('error=',response.headers['location']);self.assertEqual(row.status,'PAID')
 def test_tampered_totals_require_recalculation(self):
  row=self.create();row.other_additions=100
  with self.assertRaisesRegex(ValueError,'totales'):benefits.pay_settlement(self.db,row,self.profile,'QA','TRANSFERENCIA',self.case.fixture.bank.id,None)
if __name__=='__main__':unittest.main()
