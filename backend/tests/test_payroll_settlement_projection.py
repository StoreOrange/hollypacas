import unittest
from datetime import date,datetime
from decimal import Decimal
from unittest.mock import patch
try:
 import fitz
except ImportError:
 fitz=None
from app.core import payroll_settlement_projection as service
from app.core.payroll_settlement_projection_pdf import build
from app.routers import payroll_settlement_projection as route,payroll,web
from app.models.payroll import PayrollSettlement,PayrollSettlementDeduction,PayrollVacationMovement
from app.models.user import Branch
from app.models.attendance import HREmployee
from tests import test_payroll_settlement_debts as fixtures

class ProjectionTests(unittest.TestCase):
 def setUp(self):
  self.case=fixtures.SettlementDebtTests();self.case.setUp();self.db=self.case.db;self.profile=self.case.profile
  self.client=self.case.case.client;self.client.app.include_router(route.router)
  self.auth=patch.object(route,'_browser_admin',return_value=self.case.case.user);self.auth.start()
 def tearDown(self):self.auth.stop();self.case.tearDown()
 def calculate(self,cutoff=None,include=True):return service.calculate(self.db,self.profile.employee,cutoff or self.case.case.today,include)
 def test_projection_matches_registered_calculation_without_writes(self):
  self.case.debt();before=[self.db.query(c).count() for c in [PayrollSettlement,PayrollSettlementDeduction,web.AccountingEntry,web.ReciboCaja,PayrollVacationMovement]]
  preview=self.calculate(include=False)
  self.assertEqual([self.db.query(c).count() for c in [PayrollSettlement,PayrollSettlementDeduction,web.AccountingEntry,web.ReciboCaja,PayrollVacationMovement]],before)
  row=self.case.create();self.assertEqual(preview['payable'],row.net_amount);self.assertEqual(preview['vacation_amount'],row.vacation_amount);self.assertEqual(preview['bonus_amount'],row.bonus_amount)
 def test_commercial_calendar_salary_and_time(self):
  self.profile.contract_start=self.profile.employee.hire_date=date(2026,2,1);value=self.calculate(date(2026,11,30))
  self.assertEqual(value['commercial_days'],300);self.assertEqual(value['months'],10);self.assertEqual(value['vacation_days'],25);self.assertEqual(value['salary'],30000)
 def test_paid_through_vacation_bonus_and_seniority_recognized(self):
  self.profile.vacation_paid_through=self.profile.bonus_paid_through=self.profile.seniority_paid_through=date(2026,9,30)
  value=self.calculate(date(2026,10,14));self.assertAlmostEqual(value['vacation_days'],Decimal(14)/12,places=20);self.assertAlmostEqual(value['bonus_days'],Decimal(14)/12,places=20);self.assertAlmostEqual(value['seniority_days'],Decimal(14)/12,places=20)
 def test_high_debt_keeps_protected_bonus_and_displays_remaining(self):
  self.case.debt();value=self.calculate();self.assertEqual(value['payable'],value['bonus_amount']);self.assertGreater(value['debt_remaining'],0);self.assertEqual(value['gross']-value['debt_applied'],value['payable'])
 def test_invalid_profile_is_review_not_fabricated_zero(self):
  self.profile.monthly_salary=0
  with self.assertRaises(ValueError):self.calculate()
  self.profile.monthly_salary=30000;self.profile.employee.hire_date=date(2026,8,1)
  with self.assertRaises(ValueError):self.calculate()
 def test_future_cutoff_is_only_projection_and_no_draft_created(self):
  value=self.calculate(date(2027,1,31));self.assertEqual(value['end'],date(2027,1,31));self.assertEqual(self.db.query(PayrollSettlement).count(),0)
 def test_summary_contains_employee_dates_amounts_and_pdf_link(self):
  result=self.client.get('/payroll/settlements/summary?as_of=2026-10-14')
  self.assertEqual(result.status_code,200);self.assertEqual(result.headers['cache-control'],'no-store');self.assertIn(self.profile.employee.full_name,result.text);self.assertIn('PDF individual',result.text);self.assertIn('Total a pagar',result.text);self.assertIn('01/09/2026',result.text);self.assertEqual(self.db.query(PayrollSettlement).count(),0)
 def test_individual_mode_has_direct_pdf_cards(self):
  result=self.client.get('/payroll/settlements/summary?mode=individual&as_of=2026-10-14')
  self.assertEqual(result.status_code,200);self.assertIn('PDF individual',result.text);self.assertNotIn('class="table-responsive projection-grid"',result.text)
 def test_scope_and_cutoff_validation(self):
  self.assertEqual(self.client.get('/payroll/settlements/summary?as_of=incorrecta').status_code,400)
  with patch.object(web,'_user_scoped_branch_ids',return_value={999}):
   result=self.client.get('/payroll/settlements/summary?branch_id='+str(self.profile.employee.branch_id));self.assertEqual(result.status_code,403)
   result=self.client.get('/payroll/settlements/projection/'+str(self.profile.employee_id)+'.pdf');self.assertEqual(result.status_code,403)
 @unittest.skipUnless(fitz,"Revisión visual PDF disponible en entorno local")
 def test_pdf_is_inline_marked_draft_and_read_only(self):
  before=self.db.query(web.AccountingEntry).count();result=self.client.get(f'/payroll/settlements/projection/{self.profile.employee_id}.pdf?as_of=2026-10-14')
  self.assertEqual(result.status_code,200);self.assertIn('inline;',result.headers['content-disposition']);self.assertEqual(result.headers['cache-control'],'no-store')
  doc=fitz.open(stream=result.content,filetype='pdf');text=''.join(p.get_text() for p in doc)
  for word in ['BORRADOR','TOTAL A PAGAR','30 días','360 días',self.profile.employee.full_name]:self.assertIn(word,text)
  self.assertEqual(len(doc),1);self.assertEqual(self.db.query(web.AccountingEntry).count(),before);self.assertEqual(self.db.query(PayrollSettlement).count(),0)
 def test_existing_draft_is_reference_only_and_paid_settlement_requires_review(self):
  row=self.case.create();value=self.calculate();self.assertEqual(value['saved_draft'],row.id);self.assertEqual(self.db.query(PayrollSettlement).count(),1)
  row.status='PAID';self.db.flush()
  with self.assertRaises(ValueError):self.calculate()
 def test_invalid_employee_or_nonapplicable_scenario(self):
  self.assertEqual(self.client.get('/payroll/settlements/projection/99999.pdf').status_code,403)
  self.assertEqual(self.client.get('/payroll/settlements/summary?reason=DISMISSAL_JUSTIFIED&seniority=1').status_code,400)
 @unittest.skipUnless(fitz,"Revisión visual PDF disponible en entorno local")
 def test_pdf_builder_long_name_large_amounts_render(self):
  value=self.calculate();self.profile.employee.full_name='Colaborador de nombre largo de prueba para verificar alineación y legibilidad';data=build(value,{'trade_name':'PACAS HOLL QA'},datetime(2026,12,28))
  doc=fitz.open(stream=data,filetype='pdf');self.assertEqual(len(doc),1);self.assertIn('BORRADOR',doc[0].get_text())
