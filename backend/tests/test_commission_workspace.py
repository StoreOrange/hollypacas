"""Assignment view loads reports only on demand and keeps global/detail controls."""
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from starlette.requests import Request
from starlette.templating import Jinja2Templates
from jinja2 import ChoiceLoader,DictLoader
from tests import test_promotion_commissions as fixtures
from app.routers import web
from app.models.user import Branch

class CommissionWorkspaceTests(unittest.TestCase):
    def setUp(self):
        self.case=fixtures.PromotionCommissionsTest();self.case.setUp()
        templates=Jinja2Templates(directory='app/templates')
        templates.env.loader=ChoiceLoader([DictLoader({'base.html':'<!doctype html><html><head>{% block extra_scripts %}{% endblock %}</head><body>{% block content %}{% endblock %}</body></html>'}),templates.env.loader])
        self.app=SimpleNamespace(state=SimpleNamespace(templates=templates))
    def tearDown(self):self.case.tearDown()
    def render(self,tab='asignacion'):
        request=Request({'type':'http','method':'GET','path':'/sales/comisiones','query_string':f'start_date=2026-09-30&end_date=2026-09-30&branch_id=1&rep_start_date=2026-09-30&rep_end_date=2026-09-30&rep_branch_id=1&tab={tab}'.encode(),'headers':[],'app':self.app})
        with patch.object(web,'_scoped_branches_query',side_effect=lambda db:db.query(Branch)):
            return web.sales_comisiones(request,db=self.case.db,user=self.case.user)
    def test_assignment_does_not_build_hidden_reports(self):
        with patch.object(web,'_build_commission_reports_data',wraps=web._build_commission_reports_data) as reports:
            result=self.render();reports.assert_not_called()
        html=result.body.decode()
        self.assertIn('data-commission-view="global"',html);self.assertIn('data-commission-view="detail"',html)
        self.assertIn('id="commission-global"',html);self.assertIn('id="commission-workbench" class="d-none" hidden',html)
        self.assertEqual(len(result.context['assignment_rows']),2)
        self.assertEqual(result.context['rep_detail_rows'],[])
    def test_direct_report_link_still_builds_report(self):
        with patch.object(web,'_build_commission_reports_data',wraps=web._build_commission_reports_data) as reports:
            result=self.render('reportes');self.assertEqual(reports.call_count,1)
        self.assertEqual(len(result.context['rep_detail_rows']),2)
