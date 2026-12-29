import unittest
from datetime import date,datetime
from decimal import Decimal
from unittest.mock import patch
from uuid import uuid4
try:
 import fitz
except ImportError:
 fitz=None
from app.core import payroll_settlement_oded as special,payroll_settlement_projection as service
from app.core.payroll_settlement_projection_pdf import build
from app.models.payroll import PayrollSettlement,PayrollVacationMovement
from app.models.payroll_bonus import PayrollBonusBatch,PayrollBonusLine
from app.routers import payroll_settlement_projection as route,web
from tests import test_payroll_settlement_projection as fixtures

class OdedCaseTests(unittest.TestCase):
 def setUp(self):
  self.case=fixtures.ProjectionTests();self.case.setUp();self.db=self.case.db;self.employee=self.case.profile.employee
  self.employee.full_name='Oded Alfonso Garcia Ortiz';self.employee.employee_code='EMP-00001';self.employee.status='INACTIVE';self.employee.hire_date=None
  self.case.profile.active=False;self.case.profile.monthly_salary=5000;self.case.profile.contract_start=date(2026,4,1);self.case.profile.bonus_paid_through=date(2026,11,30);self.db.commit()
 def tearDown(self):self.case.tearDown()
 def calculate(self,include=True):return service.calculate(self.db,self.employee,date(2026,12,31),include)
 def bonus(self,payment_date=date(2026,12,15),salary=17000):
  batch=PayrollBonusBatch(operation_key=uuid4().hex,year=2026,branch_id=self.employee.branch_id,cycle_start=date(2025,12,1),cycle_end=date(2026,11,30),status='PAID',total_amount=12750,created_by='QA',payment_date=payment_date)
  self.db.add(batch);self.db.flush();self.db.add(PayrollBonusLine(batch_id=batch.id,employee_id=self.employee.id,employee_name=self.employee.full_name,employee_code=self.employee.employee_code,hire_date=date(2026,3,1),earned_from=date(2026,3,1),earned_to=date(2026,11,30),commercial_days=270,salary_basis='FIXED',salary=salary,amount=12750,evidence_json='{}',fingerprint='qa'));self.db.commit()
 def test_exact_periods_salaries_and_component_totals(self):
  value=self.calculate();one,two=value['segments']
  self.assertEqual((one['start'],one['end'],one['salary'],one['commercial_days']),(date(2026,3,1),date(2026,9,30),Decimal(17000),210))
  self.assertEqual((two['start'],two['end'],two['salary'],two['commercial_days']),(date(2026,10,1),date(2026,12,31),Decimal(37000),90))
  self.assertEqual(one['vacation_days'],Decimal('17.5'));self.assertEqual(two['vacation_days'],Decimal('7.5'))
  self.assertEqual(one['bonus_days'],Decimal('2.5'));self.assertEqual(one['bonus_amount'],Decimal('1416.67'));self.assertEqual(one['bonus_recognized_days'],Decimal(15));self.assertEqual(one['bonus_recognized_amount'],Decimal(8500));self.assertEqual(two['bonus_amount'],Decimal('9250.00'));self.assertEqual(two['bonus_recognized_days'],0)
  self.assertEqual(one['gross'],Decimal('21250.01'));self.assertEqual(two['gross'],Decimal('27750.00'));self.assertEqual(value['payable'],Decimal('49000.01'))
  self.assertEqual(two['vacation_amount'],Decimal('9250.00'));self.assertEqual(two['seniority_amount'],Decimal('9250.00'));self.assertEqual(value['commercial_days'],300);self.assertEqual(value['months'],10)
  self.assertEqual(value['gross'],sum(p['gross'] for p in value['segments']))
 def test_same_person_other_cutoff_or_other_identity_never_uses_special_rules(self):
  self.assertFalse(special.matches(self.employee,date(2026,9,30)));self.assertFalse(special.matches(self.employee,date(2026,10,31)))
  self.employee.employee_code='OTHER';self.assertFalse(special.matches(self.employee,special.CUTOFF))
  self.employee.employee_code='EMP-00001';self.employee.full_name='Otro trabajador';self.assertFalse(special.matches(self.employee,special.CUTOFF))
 def test_read_only_keeps_inactive_profile_salary_bonus_and_accounting(self):
  self.bonus();classes=[PayrollSettlement,PayrollVacationMovement,PayrollBonusLine,PayrollBonusBatch,web.AccountingEntry,web.ReciboCaja]
  before={c:self.db.query(c).count() for c in classes};value=self.calculate()
  self.assertEqual({c:self.db.query(c).count() for c in classes},before)
  self.assertEqual(self.case.profile.monthly_salary,5000);self.assertFalse(self.case.profile.active);self.assertEqual(self.case.profile.bonus_paid_through,date(2026,11,30));self.assertIsNone(self.employee.hire_date)
  self.assertEqual(value['payable'],Decimal('49000.01'));self.assertTrue(any('15/12/2026' in note and 'No se descuenta otra vez' in note for note in value['notes']))
 def test_bonus_paid_with_other_salary_requires_review(self):
  self.bonus(salary=37000)
  with self.assertRaises(ValueError):self.calculate()
 def test_historical_debt_not_silently_ignored(self):
  self.case.case.debt(1000)
  with self.assertRaises(ValueError):self.calculate()
 def test_indemnity_scenario_is_respected(self):
  value=self.calculate(False);self.assertEqual(value['payable'],Decimal('29833.34'));self.assertEqual(value['seniority_amount'],0)
 def test_route_returns_special_pdf_and_summary_for_inactive_oded(self):
  response=self.case.client.get('/payroll/settlements/summary?as_of=2026-12-31&employee_id=1')
  self.assertEqual(response.status_code,200);self.assertIn('Dos tramos',response.text);self.assertIn('49,000.01',response.text)
  pdf=self.case.client.get('/payroll/settlements/projection/1.pdf?as_of=2026-12-31')
  self.assertEqual(pdf.status_code,200);self.assertTrue(pdf.content.startswith(b'%PDF'));self.assertEqual(self.db.query(PayrollSettlement).count(),0)
 @unittest.skipUnless(fitz,'Validación visual disponible localmente')
 def test_single_page_contains_both_periods_and_only_one_combined_total(self):
  self.bonus();value=self.calculate();data=build(value,{'trade_name':'PACAS HOLL'},datetime(2026,12,29))
  pdf=fitz.open(stream=data,filetype='pdf');self.assertEqual(len(pdf),1);text=pdf[0].get_text()
  for target in ['01/03/2026','30/09/2026','01/10/2026','31/12/2026','17,000.00','37,000.00','1,416.67','9,250.00','21,250.01','27,750.00','49,000.01','15/12/2026']:self.assertIn(target,text)
  self.assertEqual(text.count('TOTAL A PAGAR DE AMBAS LIQUIDACIONES'),1)
