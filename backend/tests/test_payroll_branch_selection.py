"""Branch selection isolates employee choices and liquidation history."""
import unittest
from datetime import date
from decimal import Decimal
from unittest.mock import patch
from fastapi import HTTPException
from starlette.requests import Request
from tests import test_payroll_bonus_web as fixtures
from app.routers import payroll,web
from app.models.payroll import PayrollEmployeeProfile,PayrollSettlement
from app.models.attendance import HREmployee
from app.models.user import Branch

class BranchSelectionTests(unittest.TestCase):
 def setUp(self):
  self.fixture=fixtures.BonusWebTests();self.fixture.setUp();self.db=self.fixture.db
  self.other=Branch(code='EST',name='Esteli QA',activo=True);self.db.add(self.other);self.db.flush()
  self.employee=HREmployee(employee_code='EST-1',full_name='Empleado Esteli QA',hire_date=date(2026,2,1),branch_id=self.other.id,status='ACTIVE');self.db.add(self.employee);self.db.flush()
  self.db.add(PayrollEmployeeProfile(employee_id=self.employee.id,monthly_salary=10000,currency='NIO',contract_start=self.employee.hire_date,active=True))
  for branch,employee in [(self.other,self.employee),(self.fixture.case.case.branch,self.fixture.case.p.employee)]:
   self.db.add(PayrollSettlement(employee_id=employee.id,branch_id=branch.id,termination_date=date(2026,12,3),reason_code='OTHER',reason_detail='QA',salary_snapshot=10000,service_days=300,vacation_days=25,vacation_amount=100,bonus_days=25,bonus_amount=100,seniority_days=25,seniority_amount=100,other_additions=0,deductions_amount=0,gross_amount=300,net_amount=300,apply_seniority=True,created_by='QA',status='DRAFT'))
  self.db.commit()
 def tearDown(self):self.fixture.tearDown()
 def view(self,scope,ident):
  request=Request({'type':'http','method':'GET','path':'/payroll/settlements','query_string':b'','headers':[],'app':self.fixture.client.app})
  request.state.branding={'company_key':'hollywood_pacas'}
  with patch.object(payroll,'_browser_admin',return_value=self.fixture.user),patch.object(web,'_user_scoped_branch_ids',return_value=scope):
   return payroll.payroll_settlements(request,branch_id=str(ident),as_of='2026-12-03',db=self.db)
 def test_esteli_filters_employees_and_history_together(self):
  response=self.view({self.other.id,self.fixture.case.case.branch.id},self.other.id)
  self.assertEqual([r['employee'].id for r in response.context['accruals']],[self.employee.id])
  self.assertEqual([r.branch_id for r in response.context['settlements']],[self.other.id])
  self.assertIn(b'Sucursal de la planilla',response.body)
  self.assertIn(f'/payroll/bonuses?branch_id={self.other.id}'.encode(),response.body)
 def test_unauthorized_branch_rejected(self):
  with self.assertRaises(HTTPException) as error:self.view({self.fixture.case.case.branch.id},self.other.id)
  self.assertEqual(error.exception.status_code,403)
 def test_bonus_esteli_link_and_employee_selection(self):
  with patch.object(web,'_user_scoped_branch_ids',return_value={self.other.id,self.fixture.case.case.branch.id}):
   response=self.fixture.client.get(f'/payroll/bonuses?branch_id={self.other.id}')
  self.assertEqual(response.status_code,200)
  self.assertIn('Empleado Esteli QA',response.text)
  self.assertNotIn('Trabajador prueba',response.text)
  self.assertIn(f'name="branch_id" value="{self.other.id}"',response.text)
if __name__=='__main__':unittest.main()
