"""Default-all selection and already-generated roster, Firefox desktop/mobile."""
from datetime import date
from pathlib import Path
from playwright.sync_api import sync_playwright
from tests.test_payroll_bonus_web import BonusWebTests
from app.models.attendance import HREmployee
from app.models.payroll import PayrollEmployeeProfile

case=BonusWebTests();case.setUp()
try:
 employee=HREmployee(employee_code='ALL-QA',full_name='Otro colaborador QA',branch_id=case.case.case.branch.id,hire_date=date(2026,3,1),status='ACTIVE');case.db.add(employee);case.db.flush()
 case.db.add(PayrollEmployeeProfile(employee_id=employee.id,monthly_salary=9000,currency='NIO',contract_start=employee.hire_date,active=True));case.db.commit()
 new_html=case.client.get('/payroll/bonuses').text
 payload=case.payload();payload['employee_ids']=[str(case.case.p.employee_id),str(employee.id)]
 response=case.client.post('/payroll/bonuses/draft',data=payload,follow_redirects=False);assert 'ok=' in response.headers['location']
 existing_html=case.client.get('/payroll/bonuses').text
 script=Path('app/static/js/payroll-bonuses.js').read_text()
 with sync_playwright() as p:
  browser=p.firefox.launch(headless=True)
  for width in [1280,390]:
   for existing,html in [(False,new_html),(True,existing_html)]:
    page=browser.new_page(viewport={'width':width,'height':900});page.route('**/*',lambda route:route.abort());page.set_content(html,wait_until='domcontentloaded');page.add_script_tag(content=script)
    boxes=page.locator('.bonus-employee');master=page.locator('#bonus-select-all')
    assert boxes.count()==2 and boxes.nth(0).is_checked() and boxes.nth(1).is_checked()
    assert '14,250.00' in page.locator('#bonus-selected-total').text_content()
    if existing:
     assert boxes.nth(0).is_disabled() and boxes.nth(1).is_disabled() and master.is_disabled()
     assert page.get_by_role('link',name='Ver planilla generada',exact=True).count()==1
     assert page.get_by_role('button',name='Generar planilla en borrador',exact=True).count()==0
    else:
     assert not master.is_disabled() and master.is_checked()
     boxes.nth(0).uncheck();assert master.evaluate('(item)=>item.indeterminate')
     master.check();assert boxes.nth(0).is_checked() and boxes.nth(1).is_checked()
     selected=page.evaluate("new FormData(document.getElementById('bonus-draft-form')).getAll('employee_ids')")
     assert len(selected)==2
    print('PASS Firefox',width,'existing' if existing else 'new','roster, total and action');page.close()
  browser.close()
finally:case.tearDown()
