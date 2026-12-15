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

    def test_prices_show_usd_cost_and_two_commissions_read_only(self):
        from app.models.inventory import ExchangeRate,Producto
        from decimal import Decimal
        import json
        product=self.case.db.get(Producto,1);product.costo_producto=3700;product.precio_venta1_usd=150
        self.case.db.add(ExchangeRate(effective_date=self.case.day,period='QA',rate=37));self.case.db.commit()
        request=Request({'type':'http','headers':[]})
        with patch.object(web,'local_today',return_value=self.case.day):
            response=web.sales_commission_price_state(request,ids='1',db=self.case.db,user=self.case.user)
        result=json.loads(response.body);row=result['rows'][0]
        self.assertEqual(row['costo_usd'],100);self.assertEqual(row['precio_venta_usd'],150)
        self.assertEqual(row['comision'],10);self.assertEqual(row['comision_promocion'],2)
        self.assertEqual(product.costo_producto,Decimal(3700));self.assertEqual(product.precio_venta1_usd,150)
    def test_commission_save_cannot_change_product_cost_or_price(self):
        import asyncio
        from app.models.inventory import Producto
        product=self.case.db.get(Producto,1);before=(product.costo_producto,product.precio_venta1_usd)
        asyncio.run(web.sales_comisiones_save_prices(fixtures.request_form({'comision_1':'12.50','comision_promocion_1':'3.75','costo_producto':'1','precio_venta1_usd':'1'}),self.case.db,self.case.user))
        self.case.db.refresh(product)
        self.assertEqual((product.costo_producto,product.precio_venta1_usd),before)
        self.assertEqual(float(self.case.config.comision_usd),12.5);self.assertEqual(float(self.case.config.comision_promocion_usd),3.75)
    def test_price_refresh_is_bounded(self):
        from fastapi import HTTPException
        request=Request({'type':'http','headers':[]})
        for ids in ['', 'bad', '-1', ','.join(str(i) for i in range(1,102))]:
            with self.subTest(ids=ids),self.assertRaises(HTTPException):
                web.sales_commission_price_state(request,ids=ids,db=self.case.db,user=self.case.user)
    def test_legacy_prices_link_opens_third_tab(self):
        html=self.render('precios').body.decode()
        self.assertIn('data-commission-view="prices"',html)
        self.assertIn('"view": "prices"',html)
        self.assertNotIn('name="precio_venta1_usd"',html)
