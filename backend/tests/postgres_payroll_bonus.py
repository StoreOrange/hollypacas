"""Two simultaneous confirmations post/pay once, in a disposable local PostgreSQL schema."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4
from unittest.mock import patch
from sqlalchemy import create_engine,text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session
from app.config import get_active_database_url
from app.core import payroll_bonus as service
from app.models.payroll_bonus import PayrollBonusBatch
from tests.test_payroll_bonus import BonusTests

url=get_active_database_url()
if make_url(url).host not in {'127.0.0.1','localhost','::1'}:raise SystemExit('Local PostgreSQL only')
control=create_engine(url,echo=False);schema='qa_bonus_'+uuid4().hex
with control.begin() as db:db.execute(text(f'CREATE SCHEMA {schema}'))
engine=create_engine(url,echo=False,connect_args={'options':f'-csearch_path={schema} -clock_timeout=15000 -cstatement_timeout=30000'})
case=BonusTests()
try:
 with patch('sqlalchemy.create_engine',return_value=engine):case.setUp()
 batch=case.draft();ident=batch.id;journal=case.case.bank.id;case.db.rollback();gate=Barrier(2)
 def confirm():
  with Session(engine) as db:
   row=db.get(PayrollBonusBatch,ident);gate.wait()
   result=service.pay(db,row,'QA','TRANSFERENCIA',journal,None);db.commit();return result.status
 with ThreadPoolExecutor(max_workers=2) as pool:results=list(pool.map(lambda _:confirm(),range(2)))
 with Session(engine) as db:
  entries=db.query(case.w.AccountingEntry).filter_by(referencia=f'AGUI-PAY-{ident}').all()
  assert results==['PAID','PAID'] and len(entries)==1,(results,len(entries))
  assert entries[0].total_debe==entries[0].total_haber
 print('PASS PostgreSQL: simultaneous payment confirmations create one payment entry; both receive PAID.')
finally:
 try:case.tearDown()
 except Exception:pass
 engine.dispose()
 with control.begin() as db:db.execute(text(f'DROP SCHEMA {schema} CASCADE'))
 control.dispose()
