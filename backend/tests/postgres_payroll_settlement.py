"""Concurrent pay/void decisions cannot create a voided settlement with a payment."""
import sys,uuid
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import patch
from sqlalchemy import create_engine,text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session
from starlette.requests import Request
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from app.config import get_active_database_url
from tests.test_payroll_settlement_debts import SettlementDebtTests
from app.routers import payroll
from app.models.payroll import PayrollSettlement
from app.models.sales import AccountingEntry

url=get_active_database_url()
if make_url(url).host not in {'127.0.0.1','localhost','::1'}:raise SystemExit('Local PostgreSQL only')
control=create_engine(url,echo=False);schema='qa_settlement_'+uuid.uuid4().hex
with control.begin() as c:c.execute(text(f'CREATE SCHEMA {schema}'))
engine=create_engine(url,echo=False,connect_args={'options':f'-csearch_path={schema} -clock_timeout=15000 -cstatement_timeout=25000'})
case=SettlementDebtTests()
try:
 with patch('sqlalchemy.create_engine',return_value=engine):case.setUp()
 row=case.create();ident=row.id;journal=case.case.fixture.bank.id;case.db.commit();case.db.rollback()
 barrier=Barrier(2)
 def operation(pay):
  with Session(engine) as db:
   request=Request({'type':'http','method':'POST','path':'/payroll/settlements','query_string':b'','headers':[]})
   barrier.wait(timeout=10)
   with patch.object(payroll,'_browser_admin',return_value=case.case.user):
    result=payroll.pay_settlement(ident,request,payment_method='TRANSFERENCIA',journal_id=journal,cash_bodega_id=0,db=db) if pay else payroll.void_settlement(ident,request,reason='Anulación QA concurrente',db=db)
   return result.status_code
 with ThreadPoolExecutor(max_workers=2) as pool:
  results=[pool.submit(operation,True),pool.submit(operation,False)]
  for result in results:assert result.result(timeout=35)==303
 with Session(engine) as db:
  final=db.get(PayrollSettlement,ident)
  entries=db.query(AccountingEntry).filter_by(referencia=f'LIQ-PAY-{ident}').count()
  assert (final.status,entries) in {('PAID',1),('VOID',0)},(final.status,entries)
  print('PASS PostgreSQL pay/void race:',final.status,'payment entries',entries)
finally:
 if hasattr(case,'case'):case.tearDown()
 engine.dispose()
 with control.begin() as c:c.execute(text(f'DROP SCHEMA IF EXISTS {schema} CASCADE'))
 control.dispose()
