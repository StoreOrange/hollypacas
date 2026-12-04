"""Annual-only participants never activate ordinary payroll or accrue other benefits."""
import unittest
from datetime import date
from decimal import Decimal
from uuid import uuid4
from tests import test_payroll_bonus_web as fixtures
from app.core import payroll_bonus as service
from app.models.payroll_bonus import PayrollBonusOnlyParticipant
from app.models.payroll import PayrollBenefitAccrual,PayrollEmployeeProfile
from app.models.attendance import HREmployee
from app.routers import web

class BonusOnlyTests(unittest.TestCase):
 def setUp(self):
  self.fixture=fixtures.BonusWebTests();self.fixture.setUp();self.db=self.fixture.db;self.profile=self.fixture.case.p
  self.profile.active=False;self.profile.employee.status='INACTIVE';self.profile.contract_start=date(2026,4,1);self.profile.employee.hire_date=None;self.profile.monthly_salary=5000
  self.participant=PayrollBonusOnlyParticipant(employee_id=self.profile.employee_id,year=2026,hire_date=date(2026,3,1),reason='Incluir únicamente para aguinaldo según instrucción',created_by='QA');self.db.add(self.participant);self.db.commit()
 def tearDown(self):self.fixture.tearDown()
 def draft(self):return service.make_draft(self.db,2026,self.profile.employee.branch_id,{self.profile.employee_id:{'basis':'FIXED'}},uuid4().hex,'QA')
 def test_scoped_date_and_exact_bonus_without_global_activation(self):
  values=service.calculate(self.db,self.profile,2026)
  self.assertEqual(values['commercial_days'],270);self.assertEqual(values['amount'],Decimal('3750.00'));self.assertEqual(values['hire_date'],date(2026,3,1))
  self.assertFalse(self.profile.active);self.assertEqual(self.profile.employee.status,'INACTIVE');self.assertEqual(self.profile.contract_start,date(2026,4,1));self.assertIsNone(self.profile.employee.hire_date)
 def test_other_year_does_not_grant_eligibility(self):
  with self.assertRaisesRegex(ValueError,'activo'):service.calculate(self.db,self.profile,2027)
 def test_payment_preserves_ordinary_profile_and_creates_no_accruals(self):
  row=self.draft();self.db.commit()
  service.pay(self.db,row,'QA','TRANSFERENCIA',self.fixture.case.case.bank.id,None);self.db.commit()
  self.assertEqual(row.status,'PAID');self.assertFalse(self.profile.active);self.assertEqual(self.profile.employee.status,'INACTIVE')
  self.assertEqual(self.profile.contract_start,date(2026,4,1));self.assertIsNone(self.profile.employee.hire_date)
  self.assertEqual(self.db.query(PayrollBenefitAccrual).filter_by(employee_id=self.profile.employee_id).count(),0)
  entry=self.db.get(self.fixture.case.w.AccountingEntry,row.accounting_entry_id);self.assertEqual(entry.total_debe,entry.total_haber)
  with self.assertRaisesRegex(ValueError,'cubierto'):service.calculate(self.db,self.profile,2026)
 def test_removed_enrollment_prevents_payment(self):
  row=self.draft();self.db.flush();self.db.delete(self.participant);self.db.flush()
  with self.assertRaisesRegex(ValueError,'activo'):service.pay(self.db,row,'QA','TRANSFERENCIA',self.fixture.case.case.bank.id,None)
  self.assertEqual(row.status,'DRAFT')
 def test_last_in_screen_and_draft_even_with_lowest_employee_id(self):
  employee=HREmployee(employee_code='QA-OTHER',full_name='Zeta trabajador ordinario',hire_date=date(2026,2,1),branch_id=self.profile.employee.branch_id,status='ACTIVE');self.db.add(employee);self.db.flush()
  other=PayrollEmployeeProfile(employee_id=employee.id,monthly_salary=9000,currency='NIO',contract_start=employee.hire_date,active=True);self.db.add(other);self.db.commit()
  response=self.fixture.client.get('/payroll/bonuses?year=2026')
  self.assertEqual(response.status_code,200);self.assertLess(response.text.index('Zeta trabajador ordinario'),response.text.index(self.profile.employee.full_name))
  self.assertIn('01/03/2026',response.text);self.assertIn('Solo aguinaldo',response.text)
  choices={self.profile.employee_id:{'basis':'FIXED'},other.employee_id:{'basis':'FIXED'}}
  row=service.make_draft(self.db,2026,self.profile.employee.branch_id,choices,uuid4().hex,'QA');self.db.flush()
  self.assertEqual(row.lines[-1].employee_id,self.profile.employee_id)
 def test_exclusive_salary_base_does_not_change_ordinary_salary(self):
  self.participant.salary_base=17000;self.db.flush()
  values=service.calculate(self.db,self.profile,2026)
  self.assertEqual(values['salary'],17000);self.assertEqual(values['amount'],Decimal('12750.00'))
  self.assertEqual(self.profile.monthly_salary,5000);self.assertFalse(self.profile.active)
  row=self.draft();self.assertEqual(row.total_amount,Decimal('12750.00'))
if __name__=='__main__':unittest.main()
