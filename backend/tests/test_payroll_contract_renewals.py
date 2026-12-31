"""Renewal preserves December salary, paid debt evidence and January accrual boundary."""
import unittest
from datetime import date
from decimal import Decimal
from unittest.mock import patch
from tests import test_attendance_absences as fixtures
from app.core import payroll_contract_renewals as service
from app.core.payroll_settlement_validation import profile as validate
from app.models.payroll import (PayrollSettlement, PayrollContractRenewal, PayrollCalculation,
    PayrollEmployeeDeduction, PayrollDeductionType, PayrollSettlementDeduction, PayrollEmployeeDeductionSetting)
from app.routers import payroll, web

class RenewalTests(unittest.TestCase):
 def setUp(self):
  self.fixture=fixtures.PayrollAbsenceTests();self.fixture.setUp()
  self.db=self.fixture.db;self.profile=self.fixture.profile;self.period=self.fixture.period
  self.period.date_from=date(2026,12,16);self.period.date_to=date(2026,12,31)
  self.profile.employee.status='TERMINATED';self.profile.employee.termination_date=date(2026,12,31);self.profile.active=False
  self.profile.vacation_paid_through=self.profile.bonus_paid_through=self.profile.seniority_paid_through=date(2026,12,31)
  self.row=PayrollSettlement(employee_id=1,branch_id=1,termination_date=date(2026,12,31),reason_code='CONTRACT_END',reason_detail='Renovación',salary_snapshot=12000,gross_amount=10000,net_amount=10000,status='PAID',apply_seniority=True)
  self.db.add(self.row);self.db.commit()
 def tearDown(self):self.fixture.tearDown()
 def renew(self):return service.renew(self.db,self.profile,self.row,date(2027,1,1),'QA','Renovación autorizada')
 def test_preserves_paid_history_and_restarts_benefits(self):
  before=(self.row.net_amount,self.row.status,self.profile.employee.hire_date)
  self.renew();self.assertTrue(self.profile.active);self.assertEqual(self.profile.employee.status,'ACTIVE');self.assertIsNone(self.profile.employee.termination_date)
  self.assertEqual(self.profile.contract_start,date(2027,1,1));self.assertEqual((self.row.net_amount,self.row.status,self.profile.employee.hire_date),before)
  validate(self.profile,date(2027,1,31));values=payroll._benefit_preview(self.profile,self.profile.employee,date(2027,1,31))
  self.assertEqual(values['commercial_service_days'],30)
  for key in ('vacation_days','bonus_days','seniority_days'):self.assertEqual(values[key],Decimal('2.5'))
 def test_december_salary_and_absences_preserved(self):
  self.profile.active=True;self.profile.employee.status='ACTIVE'
  with patch.object(web,'local_today',return_value=date(2026,12,31)):payroll._calculate_period_records(self.db,self.period)
  calc=self.db.query(PayrollCalculation).one();before=(calc.base_pay,calc.days_worked,calc.late_minutes,calc.net_pay)
  self.profile.active=False;self.profile.employee.status='TERMINATED';self.db.flush();self.renew()
  with patch.object(web,'local_today',return_value=date(2026,12,31)):count,error=payroll._calculate_period_records(self.db,self.period)
  self.assertEqual((count,error),(1,None));self.assertEqual((calc.base_pay,calc.days_worked,calc.late_minutes,calc.net_pay),before);self.assertEqual(calc.base_pay,6400)
  self.assertEqual(service.payroll_start(self.db,self.profile,date(2026,12,31)),date(2020,1,1));self.assertEqual(service.payroll_start(self.db,self.profile,date(2027,1,31)),date(2027,1,1))
 def test_old_paid_contract_allowed_new_duplicate_blocked(self):
  self.assertIsNotNone(service.blocking_settlements(self.db,self.profile).first());self.renew();self.assertIsNone(service.blocking_settlements(self.db,self.profile).first())
  self.db.add(PayrollSettlement(employee_id=1,branch_id=1,termination_date=date(2027,1,31),reason_code='OTHER',reason_detail='QA',salary_snapshot=12000,gross_amount=0,net_amount=0,status='DRAFT'));self.db.flush()
  self.assertIsNotNone(service.blocking_settlements(self.db,self.profile).first())
  with self.assertRaises(ValueError):self.renew()
 def test_paid_debt_not_recharged_future_debt_kept(self):
  kind=PayrollDeductionType(code='QA-RENEW',name='QA renovación');self.db.add(kind);self.db.flush()
  debt=PayrollEmployeeDeduction(employee_id=1,deduction_type_id=kind.id,description='Aplicada',original_amount=1000,installment_amount=1000,start_date=date(2026,12,1))
  future=PayrollEmployeeDeduction(employee_id=1,deduction_type_id=kind.id,description='Futura',original_amount=2466,installment_amount=100,start_date=date(2027,1,31))
  self.db.add_all([debt,future]);self.db.flush();self.db.add_all([PayrollSettlementDeduction(settlement_id=self.row.id,employee_deduction_id=debt.id,amount=1000),PayrollEmployeeDeductionSetting(employee_id=1,deduction_type_id=kind.id,enabled=True)]);self.db.flush();self.renew()
  self.assertEqual(debt.status,'COMPLETED');self.assertEqual(future.status,'ACTIVE')
  with patch.object(web,'local_today',return_value=date(2026,12,31)):payroll._calculate_period_records(self.db,self.period)
  self.assertEqual(self.db.query(PayrollCalculation).one().deduction_lines,[]);self.assertEqual(payroll._debt_paid(self.db,debt.id)[0],1000)
 def test_invalid_cutoff_and_unpaid_rejected(self):
  with self.assertRaises(ValueError):service.renew(self.db,self.profile,self.row,date(2027,1,2),'QA','QA')
  self.row.status='DRAFT'
  with self.assertRaises(ValueError):self.renew()
  self.assertFalse(self.profile.active);self.assertEqual(self.db.query(PayrollContractRenewal).count(),0)
