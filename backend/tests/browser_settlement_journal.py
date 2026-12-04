"""Firefox selects compatible payment journals automatically on desktop and mobile."""
from unittest.mock import patch
from starlette.requests import Request
from playwright.sync_api import sync_playwright
from tests.test_payroll_settlement_debts import SettlementDebtTests
from app.routers import payroll

case=SettlementDebtTests();case.setUp()
try:
 row=case.create();bank=case.case.fixture.bank
 cash=case.case.fixture.web.AccountingJournal(code='QA-CASH',name='Caja QA',kind='CASH',branch_id=row.branch_id,voucher_type_id=bank.voucher_type_id,main_account_id=case.case.fixture.accounts[6].id,active=True)
 case.db.add(cash);case.db.commit()
 request=Request({'type':'http','method':'GET','path':'/payroll/settlements','query_string':b'','headers':[],'app':case.case.client.app});request.state.branding={'company_key':'hollywood_pacas'}
 with patch.object(payroll,'_browser_admin',return_value=case.case.user):
  html=payroll.payroll_settlements(request,branch_id=str(row.branch_id),as_of=case.case.today.isoformat(),db=case.db).body.decode()
 with sync_playwright() as p:
  browser=p.firefox.launch(headless=True)
  for width in [1280,390]:
   page=browser.new_page(viewport={'width':width,'height':900});page.route('**/*',lambda route:route.abort());page.set_content(html,wait_until='domcontentloaded')
   form=page.locator(f'form[action="/payroll/settlements/{row.id}/pay"]');method=form.locator('[name="payment_method"]');journal=form.locator('[name="journal_id"]')
   assert journal.input_value()==str(cash.id)
   method.select_option('TRANSFERENCIA');assert journal.input_value()==str(bank.id)
   assert form.locator('[name="cash_bodega_id"]').is_disabled()
   method.select_option('CHEQUE');assert journal.input_value()==str(bank.id)
   method.select_option('EFECTIVO');assert journal.input_value()==str(cash.id)
   assert journal.locator(f'option[value="{bank.id}"]').is_disabled()
   print('PASS Firefox',width,'automatic cash/bank journal and disabled incompatible options');page.close()
  browser.close()
finally:case.tearDown()
