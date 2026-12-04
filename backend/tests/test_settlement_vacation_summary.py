"""Full-period vacation explanation excludes prior payments once, even after closure."""
import unittest
from datetime import date
from decimal import Decimal
from tests import test_payroll_settlement_debts as fixtures
from app.core.payroll_settlement_vacation_summary import build
from app.models.payroll import PayrollVacationMovement

class VacationSummaryTests(unittest.TestCase):
 def setUp(self):
  self.case=fixtures.SettlementDebtTests();self.case.setUp();self.db=self.case.db;self.row=self.case.create()
 def tearDown(self):self.case.tearDown()
 def move(self,token,kind,days,amount,status='ACTIVE'):
  row=PayrollVacationMovement(operation_key=token,employee_id=self.row.employee_id,kind=kind,effective_date=date(2026,9,30),days=days,salary=30000,amount=amount,reason='QA',status=status,created_by='QA');self.db.add(row);self.db.flush();return row
 def test_full_period_less_recorded_payment_after_profile_paid_through(self):
  full=self.row.vacation_amount;self.move('a'*32,'CASH',2,2000)
  self.row.vacation_amount-=2000;self.case.profile.vacation_paid_through=self.row.termination_date
  self.move('b'*32,'SETTLEMENT',self.row.vacation_days,self.row.vacation_amount)
  result=build(self.db,self.row)
  self.assertEqual(result['gross'],full);self.assertEqual(result['paid'],2000)
  self.assertEqual(result['pending'],full-2000);self.assertEqual(result['payment_dates'],[date(2026,9,30)])
 def test_void_payment_does_not_reduce_the_balance(self):
  self.move('c'*32,'CASH',1,1000,'VOID')
  result=build(self.db,self.row);self.assertEqual(result['paid'],0);self.assertEqual(result['gross'],self.row.vacation_amount)
 def test_unreconciled_history_is_not_forced_to_match(self):
  self.move('d'*32,'CASH',2,1000)
  self.assertIsNone(build(self.db,self.row))
if __name__=='__main__':unittest.main()
