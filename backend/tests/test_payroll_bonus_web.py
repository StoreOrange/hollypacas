import re,unittest
from pathlib import Path
from unittest.mock import patch
from fastapi import FastAPI
from fastapi.testclient import TestClient
from fastapi.templating import Jinja2Templates
from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool
from tests import test_payroll_bonus as cases
from app.routers import payroll_bonuses as routes,web
from app.models.payroll_bonus import PayrollBonusBatch
from app.models.user import User,Role

class BonusWebTests(unittest.TestCase):
 def setUp(self):
  engine=create_engine('sqlite://',connect_args={'check_same_thread':False},poolclass=StaticPool);self.case=cases.BonusTests()
  with patch('sqlalchemy.create_engine',return_value=engine):self.case.setUp()
  self.db=self.case.db;self.user=User(id=1,email='qa@qa.invalid',full_name='QA',hashed_password='fixture',is_active=True,roles=[Role(name='administrador')]);self.db.add(self.user);self.db.commit()
  self.patches=[patch.object(routes,'_browser_admin',return_value=self.user),patch.object(web,'_is_pacasholl_company',return_value=True),patch.object(web,'_user_scoped_branch_ids',return_value={self.case.case.branch.id})]
  for item in self.patches:item.start()
  app=FastAPI();app.include_router(routes.router);app.state.templates=Jinja2Templates(directory=str(Path(__file__).resolve().parents[1]/'app/templates'));app.dependency_overrides[routes.get_db]=lambda:self.db
  @app.middleware('http')
  async def context(request,call_next):
   request.state.branding={'company_key':'hollywood_pacas','trade_name':'QA'};request.state.menu_links=[];request.state.has_permissions=False
   return await call_next(request)
  self.client=TestClient(app);self.client.cookies.set('access_token','qa')
 def tearDown(self):
  self.client.close()
  for item in reversed(self.patches):item.stop()
  self.case.tearDown()
 def payload(self):
  from uuid import uuid4
  response=self.client.get('/payroll/bonuses');self.assertEqual(response.status_code,200)
  token=re.search(r'name="csrf" value="([a-f0-9]+)"',response.text).group(1)
  return dict(csrf=token,operation_key=uuid4().hex,year='2026',branch_id=str(self.case.case.branch.id),reviewed='on',employee_ids=str(self.case.p.employee_id))
 def test_get_is_read_only(self):
  self.payload();self.assertEqual(self.db.query(PayrollBonusBatch).count(),0);self.assertEqual(self.db.query(web.AccountingEntry).count(),0)
 def test_create_requires_review_and_valid_csrf(self):
  data=self.payload();data['csrf']='invalid';response=self.client.post('/payroll/bonuses/draft',data=data,follow_redirects=False);self.assertEqual(response.status_code,403)
  data=self.payload();data.pop('reviewed');response=self.client.post('/payroll/bonuses/draft',data=data,follow_redirects=False);self.assertIn('error=',response.headers['location']);self.assertEqual(self.db.query(PayrollBonusBatch).count(),0)
 def test_foreign_origin_rejected(self):
  response=self.client.post('/payroll/bonuses/draft',data=self.payload(),headers={'origin':'https://other.invalid'},follow_redirects=False);self.assertEqual(response.status_code,403)
 def test_wrong_branch_never_creates_or_posts(self):
  data=self.payload();data['branch_id']='999';response=self.client.post('/payroll/bonuses/draft',data=data,follow_redirects=False);self.assertIn('error=',response.headers['location']);self.assertEqual(self.db.query(PayrollBonusBatch).count(),0)
 def test_explicit_payment_requires_exact_total_and_confirmation(self):
  data=self.payload();self.client.post('/payroll/bonuses/draft',data=data);row=self.db.query(PayrollBonusBatch).one()
  response=self.client.post(f'/payroll/bonuses/{row.id}/pay',data={'csrf':data['csrf'],'confirm_total':'1.00','confirm_payment':'on','payment_method':'TRANSFERENCIA','journal_id':str(self.case.case.bank.id)},follow_redirects=False)
  self.assertIn('error=',response.headers['location']);self.assertEqual(row.status,'DRAFT');self.assertEqual(self.db.query(web.AccountingEntry).count(),0)
 def test_equivalent_integer_confirmation_is_accepted(self):
  data=self.payload();self.client.post('/payroll/bonuses/draft',data=data);row=self.db.query(PayrollBonusBatch).one()
  response=self.client.post(f'/payroll/bonuses/{row.id}/pay',data={'csrf':data['csrf'],'confirm_total':str(int(row.total_amount)),'confirm_payment':'on','payment_method':'TRANSFERENCIA','journal_id':str(self.case.case.bank.id)},follow_redirects=False)
  self.assertIn('ok=',response.headers['location']);self.db.refresh(row);self.assertEqual(row.status,'PAID')
 def test_other_company_returns_404(self):
  with patch.object(web,'_is_pacasholl_company',return_value=False):self.assertEqual(self.client.get('/payroll/bonuses').status_code,404)
 def test_invalid_year_returns_400(self):
  self.assertEqual(self.client.get('/payroll/bonuses?year=abc').status_code,400)
  self.assertEqual(self.client.get('/payroll/bonuses/report/year.pdf?year=5000').status_code,400)
if __name__=='__main__':unittest.main()
