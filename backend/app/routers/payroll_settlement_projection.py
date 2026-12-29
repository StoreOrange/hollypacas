from datetime import date
from io import BytesIO
from fastapi import APIRouter,Depends,Request,HTTPException
from fastapi.responses import StreamingResponse
from sqlalchemy.orm import Session
from ..core.deps import get_db
from ..models.attendance import HREmployee
from ..models.user import Branch
from ..core import payroll_settlement_projection as service
from ..core.payroll_settlement_pdf import REASONS
from .attendance import _browser_admin
from . import web,payroll

router=APIRouter(tags=['Payroll'])

def parameters(db,user,as_of,branch_id,employee_id,reason,seniority):
    try:cutoff=date.fromisoformat(as_of) if as_of else web.local_today()
    except ValueError:raise HTTPException(400,'Fecha de corte inválida.')
    if reason not in REASONS:raise HTTPException(400,'Motivo no válido.')
    if seniority not in ['1','0']:raise HTTPException(400,'Selecciona si corresponde incluir indemnización.')
    if reason=='DISMISSAL_JUSTIFIED' and seniority=='1':raise HTTPException(400,'Revisa la indemnización para el escenario de despido justificado.')
    scope=web._user_scoped_branch_ids(db,user)
    query=db.query(Branch).filter(Branch.activo.is_(True))
    if scope:query=query.filter(Branch.id.in_(scope))
    branches=query.order_by(Branch.name).all();allowed={b.id for b in branches}
    if branch_id not in ['', 'all']:
        try:selected=int(branch_id)
        except ValueError:raise HTTPException(400,'Sucursal inválida.')
        if selected not in allowed:raise HTTPException(403,'Sucursal no autorizada.')
        wanted=[selected]
    else:wanted=list(allowed)
    employees=db.query(HREmployee).filter(HREmployee.branch_id.in_(wanted),HREmployee.status.in_(['ACTIVE','INACTIVE'])).order_by(HREmployee.branch_id,HREmployee.full_name).all()
    if employee_id:
        try:ident=int(employee_id)
        except ValueError:raise HTTPException(400,'Empleado inválido.')
        if ident not in {e.id for e in employees}:raise HTTPException(403,'Empleado no disponible en la sucursal seleccionada.')
    return cutoff,branches,employees

def report_data(db,user,as_of,branch_id,employee_id,reason,seniority):
    cutoff,branches,employees=parameters(db,user,as_of,branch_id,employee_id,reason,seniority)
    selected=[e for e in employees if not employee_id or e.id==int(employee_id)]
    groups=[];total=0;review_count=0
    for branch in branches:
        rows=[]
        for employee in selected:
            if employee.branch_id!=branch.id:continue
            try:
                value=service.calculate(db,employee,cutoff,seniority=='1',reason,payroll._linked_accounting())
                rows.append(dict(employee=employee,value=value,error=None));total+=value['payable']
            except ValueError as error:
                rows.append(dict(employee=employee,value=None,error=str(error)));review_count+=1
        if rows:groups.append(dict(branch=branch,rows=rows))
    return dict(branches=branches,employees=employees,groups=groups,cutoff=cutoff,branch_id=branch_id,employee_id=employee_id,reason=reason,seniority=seniority,reasons=REASONS,total=total,review_count=review_count,historical_special=any(r['value'] and r['value'].get('special_case') for g in groups for r in g['rows']))


@router.get('/payroll/settlements/summary')
def summary(request:Request,as_of:str='',branch_id:str='',employee_id:str='',reason:str='DISMISSAL_UNJUSTIFIED',seniority:str='1',mode:str='summary',db:Session=Depends(get_db)):
    user=_browser_admin(request,db)
    data=report_data(db,user,as_of,branch_id,employee_id,reason,seniority)
    return request.app.state.templates.TemplateResponse('payroll_settlement_projection.html',dict(request=request,user=user,mode=mode,**data),headers={"Cache-Control":"no-store"})


@router.get('/payroll/settlements/summary.pdf')
def summary_pdf(request:Request,as_of:str='',branch_id:str='',employee_id:str='',reason:str='DISMISSAL_UNJUSTIFIED',seniority:str='1',db:Session=Depends(get_db)):
    user=_browser_admin(request,db)
    data=report_data(db,user,as_of,branch_id,employee_id,reason,seniority)
    from ..core.payroll_settlement_summary_pdf import build
    output=build(data,web._company_profile_payload(db),web.local_now_naive())
    return StreamingResponse(BytesIO(output),media_type='application/pdf',headers={'Content-Disposition':f'inline; filename="resumen-liquidaciones-{data["cutoff"].isoformat()}.pdf"','Cache-Control':'no-store'})


@router.get('/payroll/settlements/projection/{employee_id:int}.pdf')
def individual(employee_id:int,request:Request,as_of:str='',branch_id:str='',reason:str='DISMISSAL_UNJUSTIFIED',seniority:str='1',db:Session=Depends(get_db)):
    user=_browser_admin(request,db)
    cutoff,branches,employees=parameters(db,user,as_of,branch_id,str(employee_id),reason,seniority)
    employee=next(e for e in employees if e.id==employee_id)
    try:result=service.calculate(db,employee,cutoff,seniority=='1',reason,payroll._linked_accounting())
    except ValueError as error:raise HTTPException(409,str(error))
    from ..core.payroll_settlement_projection_pdf import build
    data=build(result,web._company_profile_payload(db),web.local_now_naive())
    return StreamingResponse(BytesIO(data),media_type='application/pdf',headers={'Content-Disposition':f'inline; filename="borrador-liquidacion-{employee.id}-{cutoff.isoformat()}.pdf"','Cache-Control':'no-store'})
