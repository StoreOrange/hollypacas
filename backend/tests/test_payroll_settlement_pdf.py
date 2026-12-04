"""Settlement PDF authorization, stored data and read-only rendering."""
import unittest
from datetime import datetime
from unittest.mock import patch
from tests import test_payroll_settlement_debts as fixtures
from app.core.payroll_settlement_pdf import build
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
 def test_paid_void_and_legacy_documents_render(self):
  lines=self.db.query(PayrollSettlementDeduction).filter_by(settlement_id=self.row.id).all()
  for status in ['PAID','VOID','DRAFT']:
   self.row.status=status;self.row.void_reason='Anulación QA' if status=='VOID' else None
   if status=='DRAFT':self.row.debt_review_json=None
   data=build(self.row,{'trade_name':'PACAS HOLL QA'},datetime(2026,12,4,10),lines)
   self.assertTrue(data.startswith(b'%PDF'));self.assertGreater(len(data),2500)
if __name__=='__main__':unittest.main()
