"""Settlement PDF authorization, stored data and read-only rendering."""
import unittest
from datetime import datetime
from unittest.mock import patch
from tests import test_payroll_settlement_debts as fixtures
from app.core.payroll_settlement_pdf import build
from app.core import payroll_settlement_detail
from app.routers import payroll,web
from app.models.payroll import PayrollSettlementDeduction

class SettlementPDFTests(unittest.TestCase):
 def setUp(self):
  self.case=fixtures.SettlementDebtTests();self.case.setUp();self.db=self.case.db;self.case.debt();self.row=self.case.create()
  self.case.case.client.app.include_router(payroll.router)
 def tearDown(self):self.case.tearDown()
 def test_draft_route_opens_inline_pdf_without_posting(self):
  before=self.db.query(self.case.case.fixture.web.AccountingEntry).count()
  with patch.object(payroll,'_browser_admin',return_value=self.case.case.user):
   result=self.case.case.client.get(f'/payroll/settlements/{self.row.id}/report.pdf')
  self.assertEqual(result.status_code,200);self.assertTrue(result.content.startswith(b'%PDF'))
  self.assertEqual(result.headers['content-type'],'application/pdf')
  self.assertIn('inline;',result.headers['content-disposition']);self.assertEqual(result.headers['cache-control'],'no-store')
  self.assertEqual(self.row.status,'DRAFT');self.assertEqual(self.db.query(self.case.case.fixture.web.AccountingEntry).count(),before)
 def test_pdf_rejects_unavailable_or_unauthorized_branch(self):
  with patch.object(payroll,'_browser_admin',return_value=self.case.case.user),patch.object(web,'_user_scoped_branch_ids',return_value={999}):
   response=self.case.case.client.get(f'/payroll/settlements/{self.row.id}/report.pdf');self.assertEqual(response.status_code,403)
  with patch.object(payroll,'_browser_admin',return_value=self.case.case.user):
   response=self.case.case.client.get('/payroll/settlements/999999/report.pdf');self.assertEqual(response.status_code,404)
 def test_detail_projection_is_balanced_and_read_only(self):
  from app.core.payroll_settlement_detail import build as details
  from decimal import Decimal
  before=self.db.query(web.AccountingEntry).count()
  result=details(self.db,self.row)
  self.assertFalse(result['actual']);self.assertTrue(result['projected'])
  self.assertEqual(sum(l['debit'] for l in result['projected']),sum(l['credit'] for l in result['projected']))
  self.assertTrue(any('por seleccionar' in l['account'] for l in result['projected']))
  self.assertEqual(result['salary'],self.row.salary_snapshot)
  self.assertEqual(self.db.query(web.AccountingEntry).count(),before)
  self.assertEqual(self.row.status,'DRAFT')
 def test_detail_paid_uses_posted_entry_not_projection(self):
  from app.core.payroll_settlement_detail import build as details
  from app.core import payroll_benefits
  move=payroll_benefits.pay_settlement(self.db,self.row,self.case.profile,'QA','TRANSFERENCIA',self.case.case.fixture.bank.id,None)
  self.row.status='PAID';self.row.paid_at=datetime.utcnow();self.db.flush()
  before=self.db.query(web.AccountingEntry).count()
  result=details(self.db,self.row)
  self.assertFalse(result['projected']);self.assertTrue(result['actual'])
  self.assertEqual(result['actual'][0]['number'],self.db.get(web.AccountingEntry,move.accounting_entry_id).numero)
  self.assertEqual(result['actual'][0]['debit'],result['actual'][0]['credit'])
  self.assertEqual(self.db.query(web.AccountingEntry).count(),before)
 def test_void_detail_has_no_payment_projection(self):
  from app.core.payroll_settlement_detail import build as details
  self.row.status='VOID'
  self.assertFalse(details(self.db,self.row)['projected'])
 def test_paid_void_and_legacy_documents_render(self):
  lines=self.db.query(PayrollSettlementDeduction).filter_by(settlement_id=self.row.id).all()
  for status in ['PAID','VOID','DRAFT']:
   self.row.status=status;self.row.void_reason='Anulación QA' if status=='VOID' else None
   if status=='DRAFT':self.row.debt_review_json=None
   data=build(self.row,{'trade_name':'PACAS HOLL QA'},datetime(2026,12,4,10),lines)
   self.assertTrue(data.startswith(b'%PDF'));self.assertGreater(len(data),2500)
if __name__=='__main__':unittest.main()
