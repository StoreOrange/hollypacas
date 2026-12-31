import unittest
from calendar import monthrange
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import patch
from tests import test_attendance_absences as fixtures
from app.core.payroll_salary_days import payable_days
from app.models.payroll import PayrollCalculation, PayrollAdjustment
from app.routers import payroll, web

class SalaryDayTests(unittest.TestCase):
 def test_every_complete_half_month_has_fifteen_salary_days(self):
  for year in (2026,2028):
   for month in range(1,13):
    for first,last in ((1,15),(16,monthrange(year,month)[1])):
     period=SimpleNamespace(date_from=date(year,month,first),date_to=date(year,month,last))
     with self.subTest(year=year,month=month,first=first):self.assertEqual(payable_days(period),15)
 def test_partial_period_hire_cutoff_and_nonstandard_period(self):
  p=SimpleNamespace(date_from=date(2026,12,16),date_to=date(2026,12,31))
  self.assertEqual(payable_days(p,cutoff=date(2026,12,20)),5)
  self.assertEqual(payable_days(p,start=date(2026,12,21)),10)
  self.assertEqual(payable_days(p,start=date(2027,1,1)),0)
  self.assertEqual(payable_days(p,cutoff=date(2026,12,30)),15)
  self.assertEqual(payable_days(p,cutoff=date(2026,12,15)),0)
  p.date_from=date(2026,12,27);self.assertEqual(payable_days(p),5)

class SalaryPayrollTests(unittest.TestCase):
 def setUp(self):
  self.case=fixtures.PayrollAbsenceTests();self.case.setUp();self.db=self.case.db;self.period=self.case.period
  self.period.date_from=date(2026,12,16);self.period.date_to=date(2026,12,31);self.db.commit()
 def tearDown(self):self.case.tearDown()
 def calculate(self):
  with patch.object(web,'local_today',return_value=date(2026,12,31)):
   count,error=payroll._calculate_period_records(self.db,self.period)
  self.assertEqual((count,error),(1,None));return self.db.query(PayrollCalculation).one()
 def test_both_branches_receive_half_month_salary(self):
  for branch in (self.case.central,self.case.esteli):
   self.case.employee.branch=branch;self.period.branch=branch;self.db.commit()
   calc=self.calculate();self.assertEqual(calc.days_worked,15);self.assertEqual(calc.base_pay,6000)
 def test_manual_sixteen_day_adjustment_cannot_exceed_quincena(self):
  self.db.add(PayrollAdjustment(period_id=self.period.id,employee_id=1,adjustment_type='WORKED_DAYS',description='Legacy adjustment',amount=0,worked_days=16,created_at=datetime(2026,12,20),created_by='QA'));self.db.commit()
  calc=self.calculate();self.assertEqual(calc.days_worked,15);self.assertEqual(calc.base_pay,6000)
 def test_hire_during_period_is_prorated_and_salary_changes_do_not_change_extras(self):
  self.case.profile.contract_start=self.case.employee.hire_date=date(2026,12,21)
  calc=self.calculate();self.assertEqual(calc.days_worked,10);self.assertEqual(calc.base_pay,4000)
 def test_other_company_keeps_existing_calendar_behavior(self):
  with patch.object(payroll,'_linked_accounting',return_value=False),patch.object(payroll,'date') as today:
   today.today.return_value=date(2026,12,31)
   payroll._calculate_period_records(self.db,self.period)
  calc=self.db.query(PayrollCalculation).one();self.assertEqual(calc.days_worked,16);self.assertEqual(calc.base_pay,6400)

 def test_manual_endpoint_rejects_sixteen_days(self):
  with patch.object(payroll,'_browser_admin',return_value=SimpleNamespace(email='QA')):
   result=payroll.create_adjustment(None,period_id=self.period.id,employee_id=1,adjustment_type='WORKED_DAYS',description='QA',amount=0,worked_days='16',db=self.db)
  self.assertIn('error=Dias',result.headers['location']);self.assertEqual(self.db.query(PayrollAdjustment).count(),0)
