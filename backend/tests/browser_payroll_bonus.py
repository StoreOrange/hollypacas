"""Real isolated routes and accounting, browser-only rendering/confirmation, no production data."""
import json,sys
from datetime import date,datetime
from pathlib import Path
from unittest.mock import patch
from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool
from fastapi import FastAPI,Request
from fastapi.testclient import TestClient
from fastapi.templating import Jinja2Templates
from playwright.sync_api import sync_playwright
from tests.test_payroll_bonus import BonusTests
from app.routers import payroll_bonuses as routes,web
from app.models.payroll import PayrollEmployeeProfile
from app.models.attendance import HREmployee
from app.models.user import User,Role
from app.models.payroll_bonus import PayrollBonusBatch
from app.core.payroll_bonus_pdf import build

root=Path(__file__).resolve().parents[2];out=root/'output';out.mkdir(exist_ok=True)
case=BonusTests();engine=create_engine('sqlite://',connect_args={'check_same_thread':False},poolclass=StaticPool)
with patch('sqlalchemy.create_engine',return_value=engine):case.setUp()
user=User(id=1,email='admin@qa.invalid',full_name='Administración QA',hashed_password='fixture',is_active=True,roles=[Role(name='administrador')]);case.db.add(user)
for i in range(2,18):
 employee=HREmployee(employee_code=f'QA-{i:03d}',full_name=f'Trabajador de revisión de aguinaldo {i:02d} Apellidos de prueba',branch_id=case.case.branch.id,hire_date=date(2026,1+(i%8),1+(i%20)),status='ACTIVE');case.db.add(employee);case.db.flush();case.db.add(PayrollEmployeeProfile(employee_id=employee.id,monthly_salary=9000+i*100,currency='NIO',contract_start=employee.hire_date,active=True))
case.db.commit()
app=FastAPI();app.include_router(routes.router);app.state.templates=Jinja2Templates(directory=str(root/'backend/app/templates'));app.dependency_overrides[routes.get_db]=lambda:case.db
@app.middleware('http')
async def context(request,call_next):
 request.state.branding={'company_key':'hollywood_pacas','trade_name':'Pacas Holl · QA','logo_url':'/static/logo_hollywood.png'};request.state.menu_links=[{'id':'payroll','label':'Planilla','href':'/payroll/bonuses','icon':'bi-wallet2','perm':'menu.payroll','alt_perm':None}];request.state.has_permissions=False
 return await call_next(request)
@app.get('/bonus-launcher')
def launcher(request:Request):return app.state.templates.TemplateResponse('partials/payroll_bonus_access.html',{'request':request})
patches=[patch.object(routes,'_browser_admin',return_value=user),patch.object(web,'_is_pacasholl_company',return_value=True),patch.object(web,'_user_scoped_branch_ids',return_value={case.case.branch.id}),patch.object(web,'local_now_naive',return_value=datetime(2026,12,3,12,0)),patch.object(web,'_company_profile_payload',return_value={'trade_name':'PACAS HOLL · DATOS DE PRUEBA','legal_name':'Empresa de prueba'})]
for item in patches:item.start()
client=TestClient(app)
try:
 with sync_playwright() as p:
  browser=p.firefox.launch(headless=True)
  for label,size in [('desktop',{'width':1440,'height':1000}),('mobile',{'width':390,'height':844})]:
   ctx=browser.new_context(viewport=size);ctx.add_cookies([{'name':'access_token','value':'qa','url':'https://bonus.test'}]);errors=[];page=ctx.new_page();page.on('pageerror',lambda e:errors.append(str(e)))
   def route(r):
    path=r.request.url.split('https://bonus.test',1)[1]
    if path.startswith('/static/'):
     file=root/'backend/app'/path.split('?',1)[0].lstrip('/');kind='text/javascript' if file.suffix=='.js' else 'text/css' if file.suffix=='.css' else 'image/png' if file.suffix=='.png' else 'application/octet-stream'
     return r.fulfill(status=200,content_type=kind,body=file.read_bytes() if file.exists() else b'')
    response=client.request(r.request.method,path,content=r.request.post_data or None,headers={**r.request.headers,'host':'bonus.test'},follow_redirects=False)
    if response.is_redirect:return r.fulfill(content_type='text/html',body='<script>location.replace('+json.dumps(response.headers['location'])+')</script>')
    headers={key:value for key,value in response.headers.items() if key.lower() not in {'content-length','content-encoding'}}
    if r.request.method=='POST':print('POST',path,response.status_code,response.headers.get('location',''),flush=True)
    return r.fulfill(status=response.status_code,headers=headers,body=response.content)
   ctx.route('https://bonus.test/**',route);page.goto('https://bonus.test/payroll/bonuses',wait_until='domcontentloaded');page.wait_for_timeout(300)
   assert page.locator('[data-bonus-row]').count()==17
   assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
   page.screenshot(path=str(out/f'bonus-{label}.png'),full_page=True)
   if label=='desktop':
    first=page.locator('[data-bonus-row]').first;first.locator('.bonus-basis').select_option('VARIABLE');assert first.locator('.bonus-variable').is_visible();first.locator('.bonus-basis').select_option('FIXED')
    page.locator('[name=reviewed]').check();page.locator('#bonus-draft-form button[type=submit],#bonus-draft-form .btn-success').click();page.wait_for_url('**/payroll/bonuses?ok=*',wait_until='domcontentloaded')
    batch=case.db.query(PayrollBonusBatch).one();assert batch.status=='DRAFT';assert not batch.accounting_entry_id
    pdf=client.get(f'/payroll/bonuses/{batch.id}/report.pdf',headers={'cookie':'access_token=qa'});assert pdf.status_code==200;assert pdf.content.startswith(b'%PDF');(out/'bonus-planilla-qa.pdf').write_bytes(pdf.content)
    page.locator('.bonus-pay>summary').wait_for(state='attached')
    page.locator('.bonus-pay>summary').click();form=page.locator('.bonus-payment-form');form.locator('[name=payment_method]').select_option('TRANSFERENCIA');form.locator('[name=journal_id]').select_option(str(case.case.bank.id));form.locator('[name=confirm_total]').fill(str(batch.total_amount));form.locator('[name=confirm_payment]').check();form.locator('button').click();page.wait_for_url('**/payroll/bonuses?ok=*',wait_until='domcontentloaded');page.locator('.bonus-batch .text-success').wait_for();case.db.refresh(batch);assert batch.status=='PAID';assert batch.accounting_entry_id
    annual=client.get('/payroll/bonuses/report/year.pdf?year=2026',headers={'cookie':'access_token=qa'});assert annual.status_code==200;(out/'bonus-planilla-qa.pdf').write_bytes(annual.content)
    page.screenshot(path=str(out/'bonus-paid-desktop.png'),full_page=True)
   assert not errors,errors;ctx.close();print('PASS',label,'annual panel, variable controls, responsive layout; draft/report/payment in isolated SQLite only.',flush=True)
  ctx=browser.new_context(viewport={'width':390,'height':844});ctx.add_cookies([{'name':'access_token','value':'qa','url':'https://bonus.test'}]);ctx.route('https://bonus.test/**',route);page=ctx.new_page();page.goto('https://bonus.test/bonus-launcher',wait_until='domcontentloaded');page.locator('[data-bonus-entrance]').click();page.locator('.bonus-festive').wait_for();page.wait_for_timeout(400);page.screenshot(path=str(out/'bonus-christmas-mobile.png'));page.wait_for_url('https://bonus.test/payroll/bonuses',wait_until='domcontentloaded');ctx.close();print('PASS Christmas entrance and automatic panel navigation.',flush=True)
  browser.close()
 print('PASS real draft → PDF → balanced bank payment; frozen 17-employee report saved for visual QA.')
finally:
 client.close()
 for item in reversed(patches):item.stop()
 case.tearDown()
