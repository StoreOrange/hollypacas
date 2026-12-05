"""Reviewed annual bonus, protected from ordinary payroll deductions and double payment."""
import hashlib,json,re
from uuid import uuid4
from calendar import monthrange
from datetime import date,datetime,timedelta
from decimal import Decimal
from types import SimpleNamespace
from sqlalchemy import func,or_
from . import accounting_payroll as ledger,payroll_benefits as benefits
from ..models.payroll import PayrollEmployeeProfile,PayrollBenefitAccrual,PayrollSettlement,PayrollCalculation,PayrollPeriod
from ..models.payroll_bonus import PayrollBonusBatch,PayrollBonusLine,PayrollBonusOnlyParticipant
from ..models.attendance import HREmployee
from ..models.sales import AccountingEntryLine

ZERO=Decimal('0')
MAX_MONEY=Decimal('999999999999.99')
LAW_URL='https://www.mem.gob.ni/wp-content/uploads/2023/08/Ley-No.-185.pdf'


def cycle(year):
    if not 2000<=int(year)<=2100:raise ValueError('Año de aguinaldo inválido')
    return date(int(year)-1,12,1),date(int(year),11,30)


def commercial_days(start,end):
    """Inclusive 30/360; end-of-month dates normalize to day 30, annual cap 360."""
    if end<start:return 0
    def day(d):return 30 if d.day==monthrange(d.year,d.month)[1] else min(d.day,30)
    return max(0,min(360,(end.year-start.year)*360+(end.month-start.month)*30+day(end)-day(start)+1))


def salary_history(db,profile,year):
    rows=db.query(PayrollCalculation,PayrollPeriod).join(PayrollPeriod,PayrollCalculation.period_id==PayrollPeriod.id).filter(PayrollCalculation.employee_id==profile.employee_id,PayrollPeriod.status=='CLOSED',PayrollPeriod.date_to>=date(year,6,1),PayrollPeriod.date_to<=date(year,11,30)).all()
    values={f'{year}-{month:02d}':ZERO for month in range(6,12)}
    for calc,period in rows:
        if period.date_from.year!=period.date_to.year or period.date_from.month!=period.date_to.month:continue
        key=period.date_to.strftime('%Y-%m')
        if key in values:values[key]+=Decimal(calc.base_pay or 0)+Decimal(calc.additions_pay or 0)
    return [{'month':key,'amount':str(benefits.money(value))} for key,value in values.items()]


def fixed_salary(db,profile,cutoff):
    prior=db.query(PayrollBenefitAccrual).filter_by(employee_id=profile.employee_id).filter(PayrollBenefitAccrual.as_of<=cutoff).order_by(PayrollBenefitAccrual.as_of.desc()).first()
    if prior:return ledger.amount(prior.salary),f'Perfil salarial registrado al {prior.as_of:%d/%m/%Y}'
    prior=db.query(PayrollCalculation).join(PayrollPeriod,PayrollCalculation.period_id==PayrollPeriod.id).filter(PayrollCalculation.employee_id==profile.employee_id,PayrollPeriod.status=='CLOSED',PayrollPeriod.date_to<=cutoff,PayrollPeriod.date_to>=max(profile.contract_start or profile.employee.hire_date,date(cutoff.year,11,1))).order_by(PayrollPeriod.date_to.desc()).first()
    if prior:return ledger.amount(prior.monthly_salary),'Salario mensual de última planilla cerrada al corte'
    return ledger.amount(profile.monthly_salary),'Perfil salarial vigente: verificar que corresponde al último salario ordinario del ciclo'


def bonus_only(db,employee_id,year):
    return db.query(PayrollBonusOnlyParticipant).filter_by(employee_id=employee_id,year=year).first()


def calculate(db,profile,year,basis='FIXED',months=None,reference=''):
    start,end=cycle(year);employee=profile.employee
    participant=bonus_only(db,profile.employee_id,year)
    hired=participant.hire_date if participant else (profile.contract_start or employee.hire_date)
    if employee.status=='TERMINATED' or ((not profile.active or employee.status!='ACTIVE') and not participant):raise ValueError('El trabajador ya no está activo; revisa su liquidación final')
    if not hired:raise ValueError('Falta la fecha de ingreso laboral vigente')
    if not participant and profile.contract_start and employee.hire_date and profile.contract_start!=employee.hire_date:raise ValueError('La fecha del perfil difiere de la ficha; corrígela antes de calcular')
    if not employee.branch_id or profile.currency!='NIO':raise ValueError('Se requiere sucursal y salario en córdobas (NIO)')
    if ledger.amount(profile.monthly_salary)<=0:raise ValueError('Completa el salario mensual positivo')
    paid=profile.bonus_paid_through
    if paid and paid>=end:raise ValueError('El aguinaldo de este ciclo ya está cubierto por la fecha pagada hasta')
    if hired<start and (not paid or paid<start-timedelta(days=1)):raise ValueError('Hay períodos anteriores sin fecha de cancelación de aguinaldo. Regulariza ese historial antes del pago anual')
    earned=max(hired,start,paid+timedelta(days=1) if paid else start)
    days=commercial_days(earned,end)
    if commercial_days(hired,end)<=30:raise ValueError('Servicio de hasta un mes al corte: requiere revisión de elegibilidad (art. 93)')
    if days<=0:raise ValueError('No hay tiempo pendiente de aguinaldo en el ciclo')
    if db.query(PayrollSettlement.id).filter_by(employee_id=profile.employee_id,status='DRAFT').first():raise ValueError('Tiene una liquidación final en borrador; revísala o anúlala para evitar doble pago')
    evidence={'basis':basis,'reference':reference.strip()}
    if participant:evidence['bonus_only']={'id':participant.id,'year':participant.year,'hire_date':str(participant.hire_date),'reason':participant.reason}
    if basis=='FIXED':
        if participant and participant.salary_base is not None:
            salary=ledger.amount(participant.salary_base)
            evidence['bonus_only']['salary_base']=str(salary)
            source='Base exclusiva de aguinaldo autorizada para este ciclo'
        else:salary,source=fixed_salary(db,profile,end)
        evidence['source']=source
    elif basis=='VARIABLE':
        if not months or len(months)!=6 or len(reference.strip())<5:raise ValueError('El salario variable requiere seis importes ordinarios y una referencia del sustento')
        values=[ledger.amount(value) for value in months]
        salary=max(values);evidence['months']=[{'month':f'{year}-{month:02d}','amount':str(value)} for month,value in zip(range(6,12),values)]
        evidence['source']='Mayor salario ordinario mensual de junio a noviembre; sin horas extra ni pagos extraordinarios'
    else:raise ValueError('Selecciona salario fijo o variable')
    if salary<=0 or salary>MAX_MONEY:raise ValueError('La base salarial debe ser positiva y estar dentro del límite monetario')
    value=benefits.money(salary*days/360)
    signature={'employee':employee.id,'branch':employee.branch_id,'hire':[profile.contract_start,employee.hire_date], 'paid':paid,'profile_salary':str(profile.monthly_salary),'year':year,'earned':earned,'days':days,'salary':str(salary),'evidence':evidence,'amount':str(value)}
    fingerprint=hashlib.sha256(json.dumps(signature,sort_keys=True,default=str).encode()).hexdigest()
    return dict(employee_id=employee.id,employee_name=employee.full_name,employee_code=employee.employee_code,hire_date=hired,earned_from=earned,earned_to=end,commercial_days=days,salary_basis=basis,salary=salary,amount=value,evidence_json=json.dumps(evidence,ensure_ascii=False),fingerprint=fingerprint)


def make_draft(db,year,branch_id,choices,token,actor):
    from ..routers import web
    ledger.lock(db)
    if not re.fullmatch('[a-f0-9]{32}',token or ''):raise ValueError('Operación inválida; recarga el panel')
    existing=db.query(PayrollBonusBatch).filter_by(operation_key=token).first()
    if existing:
        if existing.year!=year or existing.branch_id!=branch_id:raise ValueError('La operación corresponde a otra planilla')
        return existing
    if year!=web.local_today().year:raise ValueError('Las nuevas planillas se calculan para el año actual; los años anteriores se consultan desde el historial')
    start,end=cycle(year)
    if end>web.local_today():raise ValueError('Espera al cierre del 30 de noviembre para generar la planilla final')
    if not choices or len(choices)>500:raise ValueError('Selecciona al menos un empleado válido')
    profiles=db.query(PayrollEmployeeProfile).filter(PayrollEmployeeProfile.employee_id.in_(choices)).order_by(PayrollEmployeeProfile.employee_id).populate_existing().with_for_update().all()
    if len(profiles)!=len(choices):raise ValueError('Hay perfiles de empleado que ya no existen')
    batch=PayrollBonusBatch(operation_key=token,year=year,branch_id=branch_id,cycle_start=start,cycle_end=end,status='DRAFT',created_by=actor,total_amount=ZERO)
    only_ids={p.employee_id for p in db.query(PayrollBonusOnlyParticipant).filter_by(year=year).all()}
    profiles.sort(key=lambda p:(p.employee_id in only_ids,p.employee_id))
    for profile in profiles:
        if profile.employee.branch_id!=branch_id:raise ValueError('Genera una planilla por sucursal')
        occupied=db.query(PayrollBonusLine.id).join(PayrollBonusBatch).filter(PayrollBonusLine.employee_id==profile.employee_id,PayrollBonusBatch.year==year,PayrollBonusBatch.status.in_(['DRAFT','PAID'])).first()
        if occupied:raise ValueError(profile.employee.full_name+': ya está incluido en una planilla activa de este año')
        values=calculate(db,profile,year,**choices[profile.employee_id])
        batch.lines.append(PayrollBonusLine(**values));batch.total_amount+=values['amount']
    batch.total_amount=ledger.amount(batch.total_amount)
    if batch.total_amount<=0 or batch.total_amount>MAX_MONEY:raise ValueError('El total de la planilla está fuera del límite monetario')
    db.add(batch);db.flush();return batch


def refresh_draft(db,batch,extra_choices,token,actor):
    """Reuse unchanged drafts; replace stale drafts with an audited VOID + DRAFT."""
    ledger.lock(db);db.refresh(batch,with_for_update=True)
    if batch.status!='DRAFT':raise ValueError('Solo se actualizan planillas en borrador')
    if not re.fullmatch('[a-f0-9]{32}',token or ''):raise ValueError('Recarga el formulario antes de actualizar la planilla')
    _,end=cycle(batch.year)
    only_ids={p.employee_id for p in db.query(PayrollBonusOnlyParticipant).filter_by(year=batch.year).all()}
    old={line.employee_id:line for line in batch.lines};covered_ids=set()
    for line in batch.lines:
        profile=db.query(PayrollEmployeeProfile).filter_by(employee_id=line.employee_id).first()
        covered=profile and profile.bonus_paid_through and (profile.bonus_paid_through>=end or (profile.employee.termination_date and profile.bonus_paid_through>=profile.employee.termination_date))
        if covered:covered_ids.add(line.employee_id)
        if not profile or (not covered and (profile.employee.branch_id!=batch.branch_id or profile.employee.status=='TERMINATED' or (line.employee_id not in only_ids and (not profile.active or profile.employee.status!='ACTIVE')))):
            raise ValueError(line.employee_name+': revisa su derecho pendiente antes de excluirlo; no hay fecha de aguinaldo cubierto')
    profiles=db.query(PayrollEmployeeProfile).join(HREmployee).filter(HREmployee.branch_id==batch.branch_id,or_((PayrollEmployeeProfile.active.is_(True)) & (HREmployee.status=='ACTIVE'),PayrollEmployeeProfile.employee_id.in_(only_ids))).all()
    if set(extra_choices)-({p.employee_id for p in profiles}|covered_ids):raise ValueError('La selección incluye colaboradores fuera del listado elegible de la sucursal')
    selected={};computed={}
    for profile in profiles:
        ident=profile.employee_id
        if ident not in old and ident not in extra_choices:continue
        if profile.employee.status=='TERMINATED' or (profile.bonus_paid_through and profile.bonus_paid_through>=end):continue
        occupied=db.query(PayrollBonusLine.id).join(PayrollBonusBatch).filter(PayrollBonusLine.employee_id==ident,PayrollBonusBatch.year==batch.year,PayrollBonusBatch.status.in_(['DRAFT','PAID']),PayrollBonusBatch.id!=batch.id).first()
        if occupied:raise ValueError(profile.employee.full_name+': ya está incluido en otra planilla activa')
        if ident in extra_choices:choice=extra_choices[ident]
        else:
            line=old[ident];evidence=json.loads(line.evidence_json)
            choice=dict(basis=line.salary_basis,months=[m['amount'] for m in evidence.get('months',[])] or None,reference=evidence.get('reference',''))
        try:computed[ident]=calculate(db,profile,batch.year,**choice)
        except ValueError as exc:raise ValueError(profile.employee.full_name+': '+str(exc))
        selected[ident]=choice
    if not selected:raise ValueError('No quedan colaboradores con aguinaldo pendiente en este borrador. Revisa o anula la planilla anterior.')
    if set(computed)==set(old) and all(old[ident].fingerprint==value['fingerprint'] and old[ident].amount==value['amount'] for ident,value in computed.items()):return batch
    batch.status='VOID';batch.voided_by=actor;batch.voided_at=datetime.utcnow();batch.void_reason='Actualización de colaboradores elegibles y pagos ya cubiertos'
    db.flush()
    replacement_token=uuid4().hex if db.query(PayrollBonusBatch.id).filter_by(operation_key=token).first() else token
    replacement=make_draft(db,batch.year,batch.branch_id,selected,replacement_token,actor)
    removed=[line.employee_name for ident,line in old.items() if ident not in selected]
    batch.void_reason=(f'Reemplazada por AG-{replacement.year}-{replacement.id:05d}. Actualización de elegibles.'+(' Se excluyen por aguinaldo cubierto: '+', '.join(removed) if removed else ''))[:400]
    db.flush();return replacement


def pay(db,batch,actor,method,journal_id,warehouse):
    from ..routers import web
    from ..routers.payroll import _benefit_preview
    ledger.lock(db)
    db.refresh(batch,with_for_update=True)
    if batch.status=='PAID':return batch
    if batch.status!='DRAFT':raise ValueError('Solo se pagan planillas en borrador')
    today=web.local_today()
    if (batch.cycle_start,batch.cycle_end)!=cycle(batch.year):raise ValueError('Las fechas del ciclo no corresponden al año de la planilla')
    if batch.cycle_end>today:raise ValueError('El ciclo aún no ha terminado')
    if method not in {'EFECTIVO','TRANSFERENCIA','CHEQUE'}:raise ValueError('Forma de pago inválida')
    setting,expense,_,liabilities=benefits.config(db);payable=liabilities[1]
    journal,source=ledger.payment_journal(db,batch,method,journal_id)
    total=sum((ledger.amount(line.amount) for line in batch.lines),ZERO)
    if total<=0 or total!=ledger.amount(batch.total_amount):raise ValueError('El total de la planilla no cuadra')
    details=[]
    for line in batch.lines:
        profile=db.query(PayrollEmployeeProfile).filter_by(employee_id=line.employee_id).populate_existing().with_for_update().one()
        db.refresh(profile.employee,with_for_update=True)
        evidence=json.loads(line.evidence_json)
        values=calculate(db,profile,batch.year,line.salary_basis,[row['amount'] for row in evidence.get('months',[])] or None,evidence.get('reference',''))
        unchanged=all(getattr(line,key)==values[key] for key in ('hire_date','earned_from','earned_to','commercial_days','salary_basis','salary','amount','fingerprint'))
        if profile.employee.branch_id!=batch.branch_id or not unchanged:raise ValueError(line.employee_name+': cambió su fecha, salario o saldo. Anula el borrador y vuelve a generarlo')
        prior=db.query(PayrollBonusLine.id).join(PayrollBonusBatch).filter(PayrollBonusLine.employee_id==line.employee_id,PayrollBonusBatch.year==batch.year,PayrollBonusBatch.status=='PAID',PayrollBonusBatch.id!=batch.id).first()
        if prior:raise ValueError('Este empleado ya tiene un pago anual registrado')
        participant=bonus_only(db,profile.employee_id,batch.year)
        if participant:
            # Annual-only participation never provisions ordinary vacations or seniority.
            accrued=db.query(PayrollBenefitAccrual).filter_by(employee_id=profile.employee_id).order_by(PayrollBenefitAccrual.as_of.desc()).with_for_update().first()
            carry=ZERO
        else:
            accrued=benefits.sync_profile(db,profile,today,actor)
            candidate=SimpleNamespace(contract_start=profile.contract_start,monthly_salary=profile.monthly_salary,vacation_paid_through=profile.vacation_paid_through,bonus_paid_through=batch.cycle_end,seniority_paid_through=profile.seniority_paid_through)
            carry=_benefit_preview(candidate,profile.employee,today)['bonus_amount']
        difference=benefits.money(Decimal(line.amount)+carry-Decimal(accrued.bonus_amount if accrued else 0))
        if difference:
            details.extend([AccountingEntryLine(cuenta=expense,debe=max(ZERO,difference),haber=max(ZERO,-difference),descripcion=f'Ajuste de base legal aguinaldo {batch.year} · {line.employee_name}'),AccountingEntryLine(cuenta=payable,debe=max(ZERO,-difference),haber=max(ZERO,difference),descripcion='Regularización de provisión anual')])
        details.append(AccountingEntryLine(cuenta=payable,debe=line.amount,haber=ZERO,descripcion=f'Aguinaldo {batch.year} · {line.employee_name}'))
        profile.bonus_paid_through=batch.cycle_end
        if accrued:accrued.bonus_amount=carry
    details.append(AccountingEntryLine(cuenta=source,debe=ZERO,haber=total,descripcion=f'Pago planilla aguinaldo {batch.year} #{batch.id}'))
    entry=ledger.posted_entry(db,batch,today,f'AGUI-PAY-{batch.id}',f'Planilla de aguinaldo {batch.year} #{batch.id}',details,actor,'EGRESO',journal)
    batch.accounting_entry_id=entry.id
    if method=='EFECTIVO':
        adapter=SimpleNamespace(branch_id=batch.branch_id,amount=total,period=SimpleNamespace(accounting_payable_id=payable.id,code=f'Aguinaldo {batch.year} #{batch.id}'))
        batch.cash_receipt_id=ledger.cash_movement(db,adapter,entry,warehouse,today,'EGRESO',source.id,actor).id
    batch.payment_date=today;batch.payment_method=method;batch.journal_id=journal.id;batch.paid_by=actor;batch.paid_at=datetime.utcnow();batch.status='PAID'
    db.flush();return batch
