"""Annual bonus UI. GETs never accrue or pay; every mutation is explicit and scoped."""
import hashlib,hmac
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from urllib.parse import quote_plus,urlparse
from uuid import uuid4
from sqlalchemy import or_
from fastapi import APIRouter,Depends,Request,HTTPException
from fastapi.responses import RedirectResponse,Response
from ..core.deps import get_db
from ..core.security import SECRET_KEY
from ..core import payroll_bonus as service,accounting_payroll as ledger
from ..models.payroll_bonus import PayrollBonusBatch,PayrollBonusLine,PayrollBonusOnlyParticipant
from ..models.payroll import PayrollEmployeeProfile,PayrollBenefitSetting
from ..models.attendance import HREmployee
from ..models.user import Branch
from ..models.inventory import Bodega
from ..models.sales import AccountingJournal,AccountingEntry
from .attendance import _browser_admin
from .payroll import _check_accounting_branch

router=APIRouter(tags=['Payroll annual bonus'])


def access(request,db):
    from . import web
    user=_browser_admin(request,db)
    if not web._is_pacasholl_company():raise HTTPException(404)
    return user


def csrf(request,user):
    return hmac.new(SECRET_KEY.encode(),f'bonus:{user.id}:{request.cookies.get("access_token","")}'.encode(),hashlib.sha256).hexdigest()


async def form_data(request,user):
    origin=request.headers.get('origin')
    if origin and urlparse(origin).netloc!=request.url.netloc:raise HTTPException(403,'Origen inválido')
    form=await request.form(max_fields=6000,max_files=0)
    if not hmac.compare_digest(str(form.get('csrf','')),csrf(request,user)):raise HTTPException(403,'Recarga el formulario antes de continuar')
    return form


def back(message,error=False,year=None,branch=None):
    return RedirectResponse('/payroll/bonuses?'+('error=' if error else 'ok=')+quote_plus(str(getattr(message,'detail',message)))+(f'&year={year}' if year else '')+(f'&branch_id={branch}' if branch else ''),303)


def scoped_batch(db,user,ident,lock=False):
    query=db.query(PayrollBonusBatch).filter_by(id=ident)
    if lock:query=query.populate_existing().with_for_update()
    row=query.first()
    if not row:raise HTTPException(404,'Planilla de aguinaldo no encontrada')
    _check_accounting_branch(db,user,row)
    return row


@router.get('/payroll/bonuses')
def home(request:Request,db=Depends(get_db)):
    from . import web
    user=access(request,db);today=web.local_today();scope=web._user_scoped_branch_ids(db,user)
    raw_year=request.query_params.get('year',str(today.year))
    try:year=int(raw_year);start,end=service.cycle(year)
    except (ValueError,TypeError):raise HTTPException(400,'Año inválido')
    branches=db.query(Branch).filter_by(activo=True).order_by(Branch.id).all()
    if scope:branches=[b for b in branches if b.id in scope]
    requested=request.query_params.get('branch_id','');branch=next((b for b in branches if str(b.id)==requested),None)
    if requested and not branch:raise HTTPException(403,'Sucursal no autorizada')
    branch=branch or (branches[0] if branches else None)
    participants={p.employee_id:p for p in db.query(PayrollBonusOnlyParticipant).filter_by(year=year).all()}
    only_ids=set(participants)
    profiles=db.query(PayrollEmployeeProfile).join(HREmployee).filter(or_((PayrollEmployeeProfile.active.is_(True)) & (HREmployee.status=='ACTIVE'),PayrollEmployeeProfile.employee_id.in_(only_ids)))
    profiles=profiles.filter(HREmployee.branch_id==branch.id).order_by(HREmployee.full_name).all() if branch else []
    profiles.sort(key=lambda p:(p.employee_id in only_ids,p.employee.full_name.casefold()))
    occupied={line.employee_id:line.batch for line in db.query(PayrollBonusLine).join(PayrollBonusBatch).filter(PayrollBonusBatch.year==year,PayrollBonusBatch.status.in_(['DRAFT','PAID'])).all() if not scope or line.batch.branch_id in scope}
    rows=[]
    for profile in profiles:
        try:values=service.calculate(db,profile,year);error=''
        except ValueError as exc:values={};error=str(exc)
        rows.append(dict(profile=profile,values=values,error=error,existing=occupied.get(profile.employee_id),history=service.salary_history(db,profile,year),bonus_only=profile.employee_id in only_ids,report_hire_date=participants[profile.employee_id].hire_date if profile.employee_id in participants else (profile.contract_start or profile.employee.hire_date)))
    batches=db.query(PayrollBonusBatch).filter_by(year=year)
    if branch:batches=batches.filter_by(branch_id=branch.id)
    elif scope:batches=batches.filter(PayrollBonusBatch.branch_id.in_(scope))
    batches=batches.order_by(PayrollBonusBatch.id.desc()).all()
    entries={entry.id:entry for entry in db.query(AccountingEntry).filter(AccountingEntry.id.in_([b.accounting_entry_id for b in batches if b.accounting_entry_id])).all()}
    journals=db.query(AccountingJournal).filter(AccountingJournal.active.is_(True),AccountingJournal.kind.in_(['CASH','BANK'])).all()
    journals=[j for j in journals if not j.branch_id or (branch and j.branch_id==branch.id)]
    warehouses=db.query(Bodega).filter_by(activo=True,branch_id=branch.id).all() if branch else []
    available_count=sum(not row['error'] and not row['existing'] for row in rows)
    existing_drafts=[batch for batch in batches if batch.status=='DRAFT']
    row_by_employee={row['profile'].employee_id:row for row in rows}
    needs_update=any(any(line.employee_id not in row_by_employee or row_by_employee[line.employee_id]['error'] or row_by_employee[line.employee_id]['values'].get('fingerprint')!=line.fingerprint for line in batch.lines) for batch in existing_drafts)
    generated_total=sum((batch.total_amount for batch in batches if batch.status in ['DRAFT','PAID']),Decimal(0))
    setting=db.get(PayrollBenefitSetting,1)
    payable=db.get(web.CuentaContable,setting.bonus_payable_id) if setting else None
    expense=db.get(web.CuentaContable,setting.expense_id) if setting else None
    return request.app.state.templates.TemplateResponse('payroll_bonuses.html',dict(request=request,user=user,year=year,today=today,start=start,end=end,rows=rows,branches=branches,branch=branch,batches=batches,entries=entries,journals=journals,warehouses=warehouses,config=setting,payable=payable,expense=expense,available_count=available_count,existing_drafts=existing_drafts,needs_update=needs_update,generated_total=generated_total,token=uuid4().hex,csrf=csrf(request,user),law_url=service.LAW_URL))


@router.post('/payroll/bonuses/draft')
async def draft(request:Request,db=Depends(get_db)):
    user=access(request,db);form=await form_data(request,user)
    year=branch=None
    try:
        year=int(form.get('year',''));branch=int(form.get('branch_id',''));_check_accounting_branch(db,user,SimpleNamespace(branch_id=branch))
        if not form.get('reviewed'):raise ValueError('Confirma las fechas y bases salariales antes de generar')
        choices={}
        for raw in form.getlist('employee_ids'):
            ident=int(raw)
            if ident in choices:raise ValueError('Empleado duplicado en la solicitud')
            basis=str(form.get(f'basis_{ident}','FIXED'))
            choices[ident]=dict(basis=basis,months=[form.get(f'month_{ident}_{i}','') for i in range(6)] if basis=='VARIABLE' else None,reference=str(form.get(f'reference_{ident}','')))
        ledger.lock(db)
        existing=db.query(PayrollBonusBatch).filter_by(year=year,branch_id=branch,status='DRAFT').order_by(PayrollBonusBatch.id.desc()).with_for_update().first()
        if existing:
            row=service.refresh_draft(db,existing,choices,str(form.get('operation_key','')),user.email)
            updated=row.id!=existing.id
            db.commit()
            return back((f'Planilla AG-{year}-{row.id:05d} actualizada con los colaboradores elegibles; se excluyen aguinaldos ya cubiertos.' if updated else f'La planilla AG-{year}-{row.id:05d} ya está generada. Abre Ver planilla generada o Planilla PDF.'),year=year,branch=branch)
        if not choices:raise ValueError('No hay colaboradores nuevos seleccionados. Los ya incluidos o pagados no se duplican.')
        row=service.make_draft(db,year,branch,choices,str(form.get('operation_key','')),user.email)
        db.commit();return back(f'AG-{row.year}-{row.id:05d} generada en borrador. No se ha pagado ni contabilizado.',year=year,branch=branch)
    except (ValueError,HTTPException,ArithmeticError) as exc:
        db.rollback();return back(exc,True,year=year,branch=branch)


@router.post('/payroll/bonuses/{ident}/pay')
async def pay(ident:int,request:Request,db=Depends(get_db)):
    user=access(request,db);form=await form_data(request,user)
    try:
        ledger.lock(db);row=scoped_batch(db,user,ident,True)
        if ledger.amount(form.get('confirm_total','0'))!=ledger.amount(row.total_amount) or not form.get('confirm_payment'):raise ValueError('Confirma el importe exacto de esta planilla antes de registrar el pago')
        service.pay(db,row,user.email,str(form.get('payment_method','')),int(form.get('journal_id','0') or 0),db.get(Bodega,int(form.get('warehouse_id','0') or 0)))
        db.commit();return back('Pago de aguinaldo registrado con su comprobante contable.',year=row.year,branch=row.branch_id)
    except (ValueError,HTTPException,ArithmeticError) as exc:
        db.rollback();return back(exc,True)


@router.post('/payroll/bonuses/{ident}/void')
async def void(ident:int,request:Request,db=Depends(get_db)):
    user=access(request,db);form=await form_data(request,user)
    try:
        ledger.lock(db);row=scoped_batch(db,user,ident,True)
        reason=str(form.get('reason','')).strip()
        if row.status!='DRAFT':raise ValueError('Solo se anulan borradores. Un pago contabilizado conserva su historial')
        if len(reason)<5:raise ValueError('Escribe el motivo de anulación')
        row.status='VOID';row.void_reason=reason[:400];row.voided_by=user.email;row.voided_at=datetime.utcnow();db.commit()
        return back('Borrador anulado, sin movimientos de dinero.',year=row.year,branch=row.branch_id)
    except (ValueError,HTTPException) as exc:db.rollback();return back(exc,True)


@router.get('/payroll/bonuses/{ident}/report.pdf')
def report(ident:int,request:Request,db=Depends(get_db)):
    from . import web
    from ..core.payroll_bonus_pdf import build
    user=access(request,db);row=scoped_batch(db,user,ident)
    data=build([row],web._company_profile_payload(db),web.local_now_naive(),False)
    return Response(data,media_type='application/pdf',headers={'Content-Disposition':f'inline; filename="aguinaldo-{row.year}-{row.id}.pdf"','Cache-Control':'no-store'})


@router.get('/payroll/bonuses/report/year.pdf')
def annual_report(request:Request,year:int,db=Depends(get_db)):
    from . import web
    from ..core.payroll_bonus_pdf import build
    user=access(request,db)
    try:service.cycle(year)
    except ValueError:raise HTTPException(400,'Año inválido')
    scope=web._user_scoped_branch_ids(db,user)
    query=db.query(PayrollBonusBatch).filter_by(year=year,status='PAID')
    if scope:query=query.filter(PayrollBonusBatch.branch_id.in_(scope))
    rows=query.order_by(PayrollBonusBatch.branch_id,PayrollBonusBatch.id).all()
    if not rows:raise HTTPException(404,'No hay pagos de aguinaldo registrados para ese año')
    return Response(build(rows,web._company_profile_payload(db),web.local_now_naive(),True),media_type='application/pdf',headers={'Content-Disposition':f'inline; filename="planilla-aguinaldo-{year}.pdf"','Cache-Control':'no-store'})
