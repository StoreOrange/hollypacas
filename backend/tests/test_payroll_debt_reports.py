import unittest
from decimal import Decimal
from unittest.mock import patch
from types import SimpleNamespace
from pathlib import Path
from starlette.templating import Jinja2Templates
from app.core.payroll_debt_reports import build
from app.routers import payroll
from app.models.payroll import PayrollEmployeeDeduction
from app.models.user import Branch
from datetime import date
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from app.database import Base
from app.models.attendance import HREmployee
from app.models.payroll import PayrollDeductionType,PayrollPeriod,PayrollCalculation,PayrollCalculationDeduction,PayrollSettlement,PayrollSettlementDeduction

class PayrollDebtReportsTests(unittest.TestCase):
 def setUp(self):
  self.fixture=self;self.engine=create_engine('sqlite:///:memory:');Base.metadata.create_all(self.engine);self.db=Session(self.engine)
  self.branch=Branch(code='central',name='Central')
  self.employee=HREmployee(employee_code='QA-1',full_name='Empleado prueba',branch=self.branch)
  self.other=HREmployee(employee_code='QA-2',full_name='Otro empleado',branch=self.branch)
  self.kind=PayrollDeductionType(code='QA',name='Préstamo',category='LOAN');self.db.add_all([self.branch,self.employee,self.other,self.kind]);self.db.flush()
  def debt(employee,amount):
   row=PayrollEmployeeDeduction(employee=employee,deduction_type_id=self.kind.id,description='Deuda QA',original_amount=amount,installment_count=10,installment_amount=100,start_date=date(2026,9,1));self.db.add(row);self.db.flush();return row
  self.debt=debt(self.employee,1000);self.debt2=debt(self.employee,500);self.foreign=debt(self.other,900)
  def period(code,status):
   offset={'Q1':1,'Q2':16,'Q3':1}[code];month=11 if code=='Q3' else 9
   row=PayrollPeriod(code=code,branch=self.branch,date_from=date(2026,month,offset),date_to=date(2026,month,15 if offset==1 else 30),pay_date=date(2026,month,15 if offset==1 else 30),status=status);self.db.add(row);self.db.flush();return row
  self.closed1=period('Q1','CLOSED');self.closed2=period('Q2','CLOSED');opened=period('Q3','DRAFT')
  self.line(self.closed1,self.debt,100,1);self.line(self.closed2,self.debt,150,2);self.line(opened,self.debt,250,3);self.line(self.closed1,self.foreign,800,1)
  settlement=PayrollSettlement(employee=self.employee,branch_id=self.branch.id,termination_date=date(2026,10,5),reason_code='QA',reason_detail='Prueba',salary_snapshot=10000,gross_amount=10000,net_amount=9950,status='PAID')
  self.db.add(settlement);self.db.flush();self.db.add(PayrollSettlementDeduction(settlement_id=settlement.id,employee_deduction_id=self.debt.id,amount=50));self.db.commit()
 def tearDown(self):self.db.close();self.engine.dispose()
 def line(self,period,debt,value,installment):
  calc=self.db.query(PayrollCalculation).filter_by(period_id=period.id,employee_id=debt.employee_id).first()
  if not calc:
   calc=PayrollCalculation(period=period,employee_id=debt.employee_id,monthly_salary=10000,base_pay=5000,gross_pay=5000,net_pay=5000);self.db.add(calc);self.db.flush()
  self.db.add(PayrollCalculationDeduction(calculation_id=calc.id,employee_deduction_id=debt.id,amount=value,installment_number=installment));self.db.flush()
 def report(self,scope=None):
  rows=[{'item':debt,**payroll._debt_schedule(self.db,debt)} for debt in self.db.query(PayrollEmployeeDeduction).all()]
  return build(rows,scope)
 def test_global_balance_matches_confirmed_deductions_not_drafts(self):
  report=self.report();self.assertEqual(report['pending_total'],Decimal('1300'))
  summary={row['employee_id']:row for row in report['summary']};self.assertEqual(summary[self.fixture.employee.id]['balance'],1200)
  self.assertEqual(sum(row['balance'] for row in report['summary']),sum(row['balance'] for row in report['pending']))
 def test_settled_debt_is_separate_and_paused_debt_stays_pending(self):
  self.fixture.line(self.fixture.closed2,self.fixture.debt2,500,1);self.fixture.debt.status='PAUSED';self.db.commit()
  report=self.report();self.assertEqual(report['pending_total'],800);self.assertEqual(report['settled_total'],500)
  self.assertEqual([row['id'] for row in report['settled']],[self.fixture.debt2.id]);self.assertEqual(report['settled'][0]['balance'],0)
  self.assertTrue(any(row['id']==self.fixture.debt.id and row['status']=='EN PAUSA' for row in report['pending']))
 def test_branch_scope_and_inactive_employee_with_debt(self):
  second=Branch(code='esteli',name='Estelí');self.db.add(second);self.db.flush();self.fixture.other.branch_id=second.id;self.fixture.employee.status='INACTIVE';self.db.commit()
  report=self.report({self.fixture.branch.id});self.assertEqual(report['pending_total'],1200);self.assertEqual(len(report['summary']),1)
  self.assertNotIn(self.fixture.foreign.id,[row['id'] for row in report['pending']])
 def test_readonly_and_template_has_three_reports(self):
  with patch.object(self.db,'commit',side_effect=AssertionError('report must not commit')):report=self.report()
  self.assertFalse(self.db.dirty);self.assertFalse(self.db.new);self.assertFalse(self.db.deleted)
  template=Jinja2Templates(directory=str(Path(__file__).resolve().parents[1]/'app/templates')).get_template('partials/payroll_debt_reports.html')
  html=template.render(debt_reports=report)
  for name in ['pdr-summary','pdr-pending','pdr-settled','1,200.00','700.00']:self.assertIn(name,html)
  self.assertIn('Exportar CSV',html)
 def test_empty_report_has_zero_totals(self):
  report=build([]);self.assertEqual(report['summary'],[]);self.assertEqual(report['pending_total'],0);self.assertEqual(report['settled_total'],0)
