"""Deposit observations wrap, escape markup, and accompany both PDF exports."""
import asyncio,io,unittest
from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace as N
from unittest.mock import MagicMock,patch
from starlette.requests import Request
from app.routers import web
from app.core.deposit_pdf import observation

class DepositPDFTests(unittest.TestCase):
 def setUp(self):
  self.branch=N(id=1,name='Central');self.box=N(id=1,branch_id=1,name='Central');self.rate=N(rate=Decimal(37))
  self.rows=[N(id=i+1,banco_id=1,banco=N(nombre='Banco QA'),vendedor=N(nombre='Vendedor QA'),fecha=date(2026,12,5),moneda='CS',monto_cs=Decimal(100),monto_usd=Decimal('2.70'),metodo='DEPOSITO_BANCARIO',observacion=f'OBS-{i+1:03d} '+'Pago <validado> & revisión de comprobante. '*8) for i in range(35)]
  self.db=MagicMock();self.db.query.return_value.filter.return_value.order_by.return_value.first.return_value=self.rate
  self.db.query.return_value.filter.return_value.filter.return_value.order_by.return_value.all.return_value=self.rows
 def pdf(self,compact=False):
  request=Request({'type':'http','method':'GET','path':'/reports/depositos/export','query_string':b'start_date=2026-12-05&end_date=2026-12-05&branch_id=1','headers':[]})
  query=MagicMock();query.order_by.return_value.all.return_value=self.rows
  branches=MagicMock();branches.order_by.return_value.all.return_value=[self.branch]
  with patch.object(web,'_enforce_permission'),patch.object(web,'_company_profile_payload',return_value={'trade_name':'PACAS HOLL QA','logo_url':''}),patch.object(web,'_resolve_logo_path',return_value=Path('/tmp/no-qa-logo.png')),patch.object(web,'_depositos_report_query',return_value=query),patch.object(web,'_scoped_branches_query',return_value=branches),patch.object(web,'_resolve_branch_bodega',return_value=(self.branch,self.box)),patch.object(web,'_vendedores_for_bodega',return_value=[]):
   response=web.sales_depositos_export(request,format='pdf',db=self.db,user=N()) if compact else web.report_depositos_export(request,db=self.db,user=N())
   async def collect():return b''.join([part async for part in response.body_iterator])
   return asyncio.run(collect())
 def test_empty_observation_adds_no_space(self):self.assertEqual(observation(N(observacion=None),300),(None,0))
 def test_markup_escaped_and_all_text_preserved(self):
  note,height=observation(N(observacion='  Pago <confirmado> & revisión\nsegunda línea  '),150)
  self.assertEqual(note.getPlainText(),'Observación: Pago <confirmado> & revisión segunda línea');self.assertGreater(height,11)
 def test_both_routes_generate_pdf_without_writes(self):
  for compact in [False,True]:
   data=self.pdf(compact);self.assertTrue(data.startswith(b'%PDF'));self.assertGreater(len(data),4000)
  self.db.add.assert_not_called();self.db.commit.assert_not_called()
if __name__=='__main__':unittest.main()
