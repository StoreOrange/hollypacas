"""No production data: shared absence rule, payroll snapshots and report reconciliation."""
import json,unittest
from datetime import date,datetime,time
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch
from contextlib import ExitStack
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from app.database import Base
from app.models.attendance import HREmployee,AttendancePolicySetting,AttendancePunch,AttendanceDevice,AttendanceDayOverride
from app.models.payroll import PayrollEmployeeProfile,PayrollPeriod,PayrollCalculation
from app.models.user import Branch
from app.core.attendance_absences import missing_minutes
from app.routers import payroll,web

class AbsenceRuleTests(unittest.TestCase):
 def setUp(self):
  self.policy=SimpleNamespace(weekday_start=time(8),weekday_overtime_start=time(17),saturday_overtime_start=time(16),expected_daily_minutes=480,break_minutes=60,break_after_minutes=360)
  self.args=dict(now=datetime(2026,11,30,18),policy=self.policy,branch=SimpleNamespace(code='central'))
 def test_full_weekday_and_saturday_schedule(self):
  self.assertEqual(missing_minutes(date(2026,11,27),**self.args),480)
  self.assertEqual(missing_minutes(date(2026,11,28),**self.args),420)
 def test_only_completed_days_central_and_no_marks(self):
  self.assertEqual(missing_minutes(date(2026,11,30),**self.args),480)
  for day,args in [(date(2026,12,1),{}),(date(2026,11,29),{}),(date(2026,11,30),{'now':datetime(2026,11,30,10)}),(date(2026,11,27),{'branch':SimpleNamespace(code='esteli')}),(date(2026,11,27),{'has_punches':True})]:
   with self.subTest(day=day,args=args):self.assertEqual(missing_minutes(day,**{**self.args,**args}),0)
 def test_employment_holidays_rest_and_justifications(self):
  for kw in [{'holiday':True},{'vacation':True},{'employee_start':date(2026,11,28)},{'employee_end':date(2026,11,26)},{'override':SimpleNamespace(full_day_justified=True,waive_lateness=False,justified_minutes=0)},{'override':SimpleNamespace(full_day_justified=False,waive_lateness=True,justified_minutes=0)}]:
   with self.subTest(kw=kw):self.assertEqual(missing_minutes(date(2026,11,27),**self.args,**kw),0)
  override=SimpleNamespace(full_day_justified=False,waive_lateness=False,justified_minutes=120)
  self.assertEqual(missing_minutes(date(2026,11,27),**self.args,override=override),360)

class PayrollAbsenceTests(unittest.TestCase):
 def setUp(self):
  self.engine=create_engine('sqlite:///:memory:');Base.metadata.create_all(self.engine);self.db=Session(self.engine)
  self.central=Branch(id=1,code='central',name='Central');self.esteli=Branch(id=2,code='esteli',name='Esteli')
  self.employee=HREmployee(id=1,employee_code='QA',full_name='Prueba',hire_date=date(2020,1,1),branch=self.central)
  self.profile=PayrollEmployeeProfile(employee=self.employee,monthly_salary=12000,contract_start=date(2020,1,1),active=True)
  self.policy=AttendancePolicySetting(weekday_start=time(8),weekday_overtime_start=time(17),saturday_overtime_start=time(16),expected_daily_minutes=480,break_minutes=60,break_after_minutes=360)
  self.period=PayrollPeriod(code='QA-1',branch=self.central,date_from=date(2026,11,27),date_to=date(2026,11,27),pay_date=date(2026,11,27),status='DRAFT')
  self.db.add_all([self.central,self.esteli,self.employee,self.profile,self.policy,self.period]);self.db.commit()
  self.patches=ExitStack();self.patches.enter_context(patch.object(web,'_is_pacasholl_company',return_value=True));self.patches.enter_context(patch('app.core.utils.local_now_naive',return_value=datetime(2026,11,30,18)));self.patches.enter_context(patch.object(web,'local_today',return_value=date(2026,11,30)))
 def tearDown(self):self.patches.close();self.db.close();self.engine.dispose()
 def test_missing_day_deducts_8_hours_and_kardex_reconciles(self):
  count,error=payroll._calculate_period_records(self.db,self.period);self.assertEqual(count,1);self.assertIsNone(error)
  calc=self.db.query(PayrollCalculation).one();self.assertEqual(calc.late_minutes,480);self.assertEqual(calc.late_deduction,400);self.assertEqual(calc.net_pay,0)
  self.assertEqual(json.loads(calc.absence_snapshot_json),[{'date':'2026-11-27','minutes':480}])
  rows,summary=payroll._build_employee_kardex(self.db,self.period,calc);self.assertEqual(summary['difference'],0);self.assertTrue(any(row['type']=='AUSENCIA' and row['debit']==400 for row in rows))
  self.period.status='CLOSED';self.db.commit();rows,summary=payroll._build_employee_kardex(self.db,self.period,calc);self.assertEqual(summary['difference'],0)
 def test_esteli_keeps_automatic_pay_and_legacy_closed_has_no_new_absence(self):
  self.period.branch=self.esteli;self.employee.branch=self.esteli;self.db.commit()
  payroll._calculate_period_records(self.db,self.period);calc=self.db.query(PayrollCalculation).one();self.assertEqual(calc.late_minutes,0);self.assertEqual(calc.net_pay,400)
  self.period.branch=self.central;self.employee.branch=self.central;self.period.status='CLOSED';calc.absence_snapshot_json=None;self.db.commit()
  rows,summary=payroll._build_employee_kardex(self.db,self.period,calc);self.assertEqual(summary['difference'],0);self.assertFalse(any(row['type']=='AUSENCIA' for row in rows))
 def test_partial_marks_do_not_become_full_day_and_other_company_unchanged(self):
  device=AttendanceDevice(code='QA',name='Reloj');self.db.add(device);self.db.flush()
  self.db.add(AttendancePunch(source_event_key='QA-ENTRY',device=device,device_user_id='1',employee=self.employee,occurred_at=datetime(2026,11,27,9),work_code='MANUAL_ENTRY'));self.db.commit()
  result=payroll._employee_time(self.db,1,self.period,self.policy,{},include_details=True);self.assertEqual(result[3],60);self.assertFalse(any(row.get('absence_minutes') for row in result[4]))
  self.db.query(AttendancePunch).delete();self.db.commit()
  with patch.object(web,'_is_pacasholl_company',return_value=False):self.assertEqual(payroll._employee_time(self.db,1,self.period,self.policy,{})[3],0)
 def test_full_and_partial_justifications_and_vacation_are_respected_in_payroll(self):
  override=AttendanceDayOverride(employee_id=1,work_date=date(2026,11,27),full_day_justified=True)
  self.db.add(override);self.db.commit();self.assertEqual(payroll._employee_time(self.db,1,self.period,self.policy,{})[3],0)
  override.full_day_justified=False;override.justified_minutes=120;self.db.commit()
  self.assertEqual(payroll._employee_time(self.db,1,self.period,self.policy,{})[3],360)
  with patch('app.core.payroll_benefits.rest_dates',return_value={date(2026,11,27)}):self.assertEqual(payroll._employee_time(self.db,1,self.period,self.policy,{})[3],0)
 def test_control_and_payroll_show_same_absence_and_future_days_pending(self):
  from app.routers import attendance
  class Templates:
   def TemplateResponse(self,name,context):return context
  request=SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(templates=Templates())))
  with patch.object(attendance,'_browser_admin',return_value=SimpleNamespace(id=1)):
   data=attendance.attendance_control_page(request,date_from='2026-11-27',date_to='2026-11-27',area_id='',search='',db=self.db)
   row=data['groups'][0]['rows'][0];self.assertEqual(row['late_minutes'],480);self.assertEqual(row['status_label'],'Ausencia sin marcadas')
   data=attendance.attendance_control_page(request,date_from='2026-12-01',date_to='2026-12-01',area_id='',search='',db=self.db)
   row=data['groups'][0]['rows'][0];self.assertEqual(row['late_minutes'],0);self.assertEqual(row['status_label'],'Jornada pendiente');self.assertEqual(data['totals']['absent'],0)

 def test_daily_rounding_matches_saved_total(self):
  self.profile.monthly_salary=12001;self.period.date_from=date(2026,11,23);self.period.date_to=date(2026,11,25);self.db.commit()
  payroll._calculate_period_records(self.db,self.period);calc=self.db.query(PayrollCalculation).one()
  self.assertEqual(calc.late_deduction,Decimal('1200.10'))
  rows,summary=payroll._build_employee_kardex(self.db,self.period,calc);self.assertEqual(summary['difference'],0)
