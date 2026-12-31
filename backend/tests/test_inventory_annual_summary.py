import asyncio,io,unittest
from datetime import date,datetime
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from contextlib import ExitStack
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from starlette.requests import Request
from reportlab.pdfgen import canvas
from reportlab.lib.pagesizes import A4
from app.database import Base
from app.routers import web
from app.models.inventory import Producto,Bodega,IngresoInventario,IngresoItem,IngresoTipo
from app.models.sales import VentaFactura,VentaItem,Cliente
from app.models.user import Branch
from app.models.returns import CustomerReturn
from app.core import inventory_annual_summary as service
from app.core.inventory_annual_summary_pdf import draw
try:import fitz
except ImportError:fitz=None

class SummaryTests(unittest.TestCase):
 def setUp(self):
  self.engine=create_engine('sqlite:///:memory:');Base.metadata.create_all(self.engine);self.db=Session(self.engine)
  self.db.add_all([Branch(id=1,code='central',name='Central'),Branch(id=2,code='esteli',name='Esteli'),Bodega(id=1,code='C',name='Central',branch_id=1),Bodega(id=2,code='E',name='Esteli',branch_id=2),IngresoTipo(id=1,nombre='Compra'),Cliente(id=1,nombre='QA')])
  for i,name,cost,active in [(1,'Zeta',10,True),(2,'Álfa',20,True),(3,'Beta',5,False),(4,'Nueva',10,True),(5,'Sin costo',0,True)]:
   self.db.add(Producto(id=i,cod_producto='P'+str(i),descripcion=name,costo_producto=cost,activo=active))
  self.db.flush()
  for i,pid,day in [(1,1,date(2025,1,1)),(2,2,date(2026,1,1)),(3,4,date(2026,12,30))]:
   ing=IngresoInventario(id=i,tipo_id=1,bodega_id=1,fecha=day,moneda='NIO');self.db.add(ing);self.db.flush();self.db.add(IngresoItem(ingreso_id=i,producto_id=pid,cantidad=50,costo_unitario_cs=10))
  for i,pid,qty,revenue,day,warehouse,status in [(1,1,10,180,datetime(2026,12,31,23,59,59),1,'ACTIVA'),(2,3,30,300,datetime(2026,1,1),1,'ACTIVA'),(3,2,99,999,datetime(2026,6,1),1,'ANULADA'),(4,1,99,999,datetime(2026,6,1),2,'ACTIVA'),(5,1,99,999,datetime(2027,1,1),1,'ACTIVA'),(6,1,99,999,datetime(2025,12,31),1,'ACTIVA')]:
   self.db.add(VentaFactura(id=i,numero='QA'+str(i),bodega_id=warehouse,fecha=day,moneda='NIO',total_cs=revenue,estado=status,setato_excluida=True));self.db.flush()
   self.db.add(VentaItem(id=i,factura_id=i,producto_id=pid,cantidad=qty,subtotal_cs=200 if i==1 else revenue))
  self.db.flush()
  self.db.add(CustomerReturn(operation_key='QA',factura_id=1,item_id=1,cliente_id=1,bodega_id=1,cantidad=2,monto_cs=36,costo_cs=20,tipo='CANJE',motivo='QA',usuario_registro='QA',created_at=datetime(2026,12,31,23,59,59),ingreso_id=1))
  self.db.commit();self.balances={(1,1):D(8),(2,1):D(20),(3,1):D(0),(4,1):D(4),(5,1):D(2)}
 def tearDown(self):self.db.close();self.engine.dispose()
 def build(self,warehouses=[1]):return service.build(self.db,warehouses,lambda *args:self.balances,date(2026,12,31))
 def test_full_year_net_sales_returns_discounts_inactive_and_scope(self):
  result=self.build();self.assertEqual(result['units'],38);self.assertEqual(result['revenue'],444);self.assertEqual(result['evaluated'],5);self.assertEqual(result['sold_pct'],40)
  self.assertEqual(result['best_sellers'][0]['code'],'P3');self.assertEqual(result['best_gains'][0]['profit'],150)
  self.assertEqual(result['best_sellers'][1]['revenue'],144);self.assertEqual(result['best_sellers'][1]['stock'],8)
  self.assertEqual(self.build([])['evaluated'],0);self.assertFalse(self.db.dirty);self.assertFalse(self.db.new)
 def test_services_do_not_inflate_inventory_activity(self):
  self.db.get(Producto,1).servicio_producto=True;self.db.flush()
  result=self.build();self.assertEqual(result['revenue'],300);self.assertEqual(result['evaluated'],4)
 def test_new_receipt_not_classified_as_stagnant_and_missing_cost_visible(self):
  result=self.build();self.assertEqual(result['risk_count'],2);self.assertEqual(result['risks'][0]['code'],'P2');self.assertEqual(result['risk_cost'],400);self.assertEqual(result['missing_cost'],1)
  self.assertNotIn('P4',[r['code'] for r in result['risks']])
 def test_discount_is_allocated_proportionally_over_all_invoice_items(self):
  self.db.add(VentaItem(factura_id=1,producto_id=5,cantidad=1,subtotal_cs=100));self.db.get(VentaFactura,1).total_cs=270;self.db.flush()
  result=self.build();self.assertEqual(result['revenue'],534);self.assertEqual(result['sold_count'],3)
 def test_sort_preserves_real_balances_costs_and_accent_order(self):
  rows=[dict(codigo='B',descripcion='Zeta',cantidad=D('12'),costo_total=D('12')),dict(codigo='A',descripcion='Álfa',cantidad=D('8'),costo_total=D('99')),dict(codigo='C',descripcion='Beta',cantidad=D('8'),costo_total=D('7')),dict(codigo='D',descripcion='Delta',cantidad=D('-3'),costo_total=D('-7'))]
  before=[dict(r) for r in rows]
  self.assertEqual([r['codigo'] for r in service.sort_rows(rows,'saldo_desc')],['B','A','C','D'])
  self.assertEqual([r['codigo'] for r in service.sort_rows(rows,'alfabetico')],['A','C','D','B']);self.assertEqual(rows,before)
 def patches(self):
  stack=ExitStack();stack.enter_context(patch.object(web,'_scoped_branches_query',side_effect=lambda db:db.query(Branch)));stack.enter_context(patch.object(web,'_scoped_bodegas_query',side_effect=lambda db:db.query(Bodega)));stack.enter_context(patch.object(web,'_balances_by_bodega',return_value=self.balances));stack.enter_context(patch.object(web,'_is_pacasholl_company',return_value=False));stack.enter_context(patch.object(web,'_enforce_permission'));stack.enter_context(patch.object(web,'local_today',return_value=date(2026,12,31)));stack.enter_context(patch.object(web,'local_now_naive',return_value=datetime(2026,12,31,14)));return stack
 def test_web_filters_template_and_pdf_preserve_current_scope(self):
  class Templates:
   def TemplateResponse(self,name,context):return context
  req=Request({'type':'http','method':'GET','path':'/reports/inventario-consolidado','query_string':b'branch_id=1&order=alfabetico','headers':[],'app':SimpleNamespace(state=SimpleNamespace(templates=Templates()))})
  with self.patches():result=web.report_inventory_consolidated(req,self.db,SimpleNamespace())
  self.assertEqual(result['sort_order'],'alfabetico');self.assertEqual(result['branch_label'],'Central');self.assertEqual(result['annual']['revenue'],444)
  self.assertEqual([r['descripcion'] for r in result['rows']],['Álfa','Nueva','Sin costo','Zeta'])
 @unittest.skipUnless(fitz,'PDF visual validation locally')
 def test_full_pdf_adds_exactly_one_last_summary_page(self):
  req=Request({'type':'http','method':'GET','path':'/reports/inventario-consolidado/pdf','query_string':b'branch_id=1&order=saldo_desc','headers':[]})
  with self.patches(),patch.object(web,'_company_profile_payload',return_value={'trade_name':'QA'}),patch.object(web,'_resolve_logo_path',return_value=Path('/no-logo')):
   response=web.report_inventory_consolidated_pdf(req,self.db,SimpleNamespace())
   async def collect():return b''.join([part async for part in response.body_iterator])
   pdf=fitz.open(stream=asyncio.run(collect()),filetype='pdf')
  self.assertEqual(len(pdf),2);self.assertIn('ROTACIÓN DE INVENTARIO',pdf[-1].get_text());self.assertIn('444.00',pdf[-1].get_text());self.assertIn('Saldo',pdf[-1].get_text())
 @unittest.skipUnless(fitz,'PDF visual validation locally')
 def test_summary_long_product_names_stays_one_page(self):
  result=self.build()
  for key in ('risks','best_sellers','best_gains'):
   result[key]=[dict(result['best_sellers'][1],code='CODIGO-LARGO-PRUEBA',name='Producto de nombre largo con descripción y detalles adicionales para revisar impresión',reason='Sin ventas netas en 2026') for _ in range(3)]
  data=io.BytesIO();c=canvas.Canvas(data,pagesize=A4);draw(c,result,*A4,'Central y Estelí',datetime(2026,12,31,14));c.save();pdf=fitz.open(stream=data.getvalue(),filetype='pdf')
  self.assertEqual(len(pdf),1);self.assertIn('Control de datos',pdf[0].get_text())

class WarehouseFilterTests(unittest.TestCase):
 setUp=SummaryTests.setUp
 tearDown=SummaryTests.tearDown
 patches=SummaryTests.patches
 def test_custodio_filter_matches_only_its_own_real_stock_and_activity(self):
  self.db.add(Bodega(id=3,code='ct',name='Custodio',branch_id=1));self.db.flush()
  self.balances[(1,3)]=D(9)
  with self.patches():
   rows,qty,cost,branches,selected,warehouses=web._inventory_consolidated_data(self.db,'1','3')
  self.assertEqual([w.id for w in warehouses],[3]);self.assertEqual(qty,9);self.assertEqual(rows[0]['cantidad'],9)
  self.assertEqual(rows[0]['codigo'],'P1');self.assertEqual(selected.id,1)
 def test_wrong_branch_or_unavailable_warehouse_does_not_fall_back_to_all(self):
  from fastapi import HTTPException
  with self.patches():
   for branch,warehouse in [('2','1'),('all','999'),('all','wrong')]:
    with self.subTest(branch=branch,warehouse=warehouse),self.assertRaises(HTTPException):
     web._inventory_consolidated_data(self.db,branch,warehouse)

 def test_web_selection_is_preserved_and_summary_uses_only_custodio(self):
  self.db.add(Bodega(id=3,code='ct',name='Custodio',branch_id=1));self.db.flush();self.balances[(1,3)]=D(9)
  class Templates:
   def TemplateResponse(self,name,context):return context
  req=Request({'type':'http','method':'GET','path':'/reports/inventario-consolidado','query_string':b'branch_id=all&bodega_id=3&order=saldo_desc','headers':[],'app':SimpleNamespace(state=SimpleNamespace(templates=Templates()))})
  with self.patches():result=web.report_inventory_consolidated(req,self.db,SimpleNamespace())
  self.assertEqual(result['selected_warehouse'],'3');self.assertEqual(result['branch_label'],'Central · Custodio');self.assertEqual(result['total_qty'],9)
  self.assertEqual(result['annual']['revenue'],0);self.assertEqual(result['annual']['evaluated'],1)
