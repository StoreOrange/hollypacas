from calendar import monthrange
from datetime import date, datetime, time, timedelta
from decimal import Decimal, ROUND_CEILING, ROUND_HALF_UP
from io import BytesIO
import json
from typing import List, Optional
from urllib.parse import quote_plus

from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.responses import RedirectResponse, StreamingResponse
from sqlalchemy import func, or_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from ..core.deps import get_db
from ..models.attendance import AttendanceDayOverride, AttendanceDeviceUser, AttendancePolicySetting, AttendancePunch, HRArea, HREmployee, HRPosition
from ..models.user import Branch
from ..models.payroll import (
    PayrollAdjustment,
    PayrollCalculation,
    PayrollCalculationDeduction,
    PayrollDeductionType,
    PayrollDeductionOverride,
    PayrollEmployeeDeduction,
    PayrollEmployeeDeductionSetting,
    PayrollEmployeeProfile,
    PayrollHoliday,
    PayrollPayment,
    PayrollPeriod,
    PayrollSettlement,
    PayrollSettlementDeduction,
)
from .attendance import _attendance_day_bounds, _browser_admin, _unique_catalog_code

from ..core import payroll_salary_days
from ..core import payroll_contract_renewals as contract_renewals
from ..core import accounting_payroll as payroll_ledger
from ..models.payroll import PayrollAccountingSetting
from ..models.sales import AccountingJournal, CuentaContable
from ..models.inventory import Bodega

router = APIRouter(tags=["Payroll"])
MONEY = Decimal("0.01")


def _linked_accounting():
    from . import web
    return web._is_pacasholl_company()


def _ledger_error(db, period_id, error):
    db.rollback()
    message = str(error.detail if isinstance(error, HTTPException) else error)
    return RedirectResponse(f'/payroll?period_id={period_id}&error='+quote_plus(message), status_code=303)


def _check_accounting_branch(db, user, period):
    from . import web
    allowed=web._user_scoped_branch_ids(db,user)
    if allowed and period.branch_id not in allowed:
        raise HTTPException(403,'No tiene acceso a esta sucursal de planilla')



def _money(value) -> Decimal:
    return Decimal(str(value or 0)).quantize(MONEY, rounding=ROUND_HALF_UP)


def _format_money(value) -> str:
    return f"{_money(value):,.2f}"


def _debt_paid(db: Session, debt_id: int) -> tuple[Decimal, int]:
    paid, installments = (
        db.query(func.sum(PayrollCalculationDeduction.amount), func.count(PayrollCalculationDeduction.id))
        .join(PayrollCalculation, PayrollCalculation.id == PayrollCalculationDeduction.calculation_id)
        .join(PayrollPeriod, PayrollPeriod.id == PayrollCalculation.period_id)
        .filter(
            PayrollCalculationDeduction.employee_deduction_id == debt_id,
            PayrollCalculationDeduction.amount > 0,
            PayrollPeriod.status == "CLOSED",
        )
        .one()
    )
    settled, settled_count = db.query(func.sum(PayrollSettlementDeduction.amount),func.count(PayrollSettlementDeduction.id)).join(PayrollSettlement,PayrollSettlement.id==PayrollSettlementDeduction.settlement_id).filter(PayrollSettlementDeduction.employee_deduction_id==debt_id,PayrollSettlement.status=='PAID').one()
    return _money(paid)+_money(settled), int(installments or 0)+int(settled_count or 0)


def _next_pay_date(value: date) -> date:
    if value.day <= 15:
        return value.replace(day=15)
    return value.replace(day=monthrange(value.year, value.month)[1])


def _advance_pay_date(value: date) -> date:
    if value.day <= 15:
        return value.replace(day=monthrange(value.year, value.month)[1])
    year = value.year + (1 if value.month == 12 else 0)
    month = 1 if value.month == 12 else value.month + 1
    return date(year, month, 15)


def _debt_schedule(db: Session, debt: PayrollEmployeeDeduction, visited=None) -> dict:
    visited = set(visited or ())
    paid, paid_installments = _debt_paid(db, debt.id)
    balance = max(Decimal("0"), _money(debt.original_amount) - paid)
    installment = max(MONEY, _money(debt.installment_amount))
    remaining_installments = int((balance / installment).to_integral_value(rounding=ROUND_CEILING)) if balance else 0
    dependency_waiting = False
    dependency_end = None
    dependency = None
    has_dependents = db.query(PayrollEmployeeDeduction.id).filter(
        PayrollEmployeeDeduction.depends_on_id == debt.id
    ).first() is not None
    if debt.depends_on_id and debt.depends_on_id not in visited:
        dependency = db.query(PayrollEmployeeDeduction).filter(PayrollEmployeeDeduction.id == debt.depends_on_id).first()
        if dependency:
            dependency_data = _debt_schedule(db, dependency, visited | {debt.id})
            dependency_waiting = dependency_data["balance"] > 0
            dependency_end = dependency_data["projected_end"]
    if balance <= 0:
        display_status = "PAGADA"
    elif debt.status == "PAUSED" and (not debt.paused_until or debt.paused_until > date.today()):
        display_status = "EN PAUSA"
    elif dependency_waiting:
        display_status = "ESPERANDO"
    else:
        display_status = "ACTIVA"
    projected_end = None
    if remaining_installments and not (debt.status == "PAUSED" and not debt.paused_until):
        projected_start = max(date.today(), debt.start_date, debt.paused_until or debt.start_date)
        if dependency_waiting:
            if dependency_end:
                projected_start = _advance_pay_date(dependency_end)
            else:
                projected_start = None
        if projected_start:
            projected_end = _next_pay_date(projected_start)
            for _ in range(remaining_installments - 1):
                projected_end = _advance_pay_date(projected_end)
    return {
        "paid": paid,
        "paid_installments": paid_installments,
        "balance": balance,
        "remaining_amount": balance,
        "remaining_installments": remaining_installments,
        "display_status": display_status,
        "projected_end": projected_end,
        "dependency_waiting": dependency_waiting,
        "dependency": dependency,
        "next_available_date": _advance_pay_date(projected_end) if projected_end else None,
        "has_dependents": has_dependents,
    }


def _next_employee_code(db: Session) -> str:
    next_id = (db.query(func.max(HREmployee.id)).scalar() or 0) + 1
    while True:
        code = f"EMP-{next_id:05d}"
        if not db.query(HREmployee.id).filter(HREmployee.employee_code == code).first():
            return code
        next_id += 1


def _benefit_preview(profile: PayrollEmployeeProfile, employee: HREmployee, as_of: date) -> dict:
    start = profile.contract_start or employee.hire_date
    salary = _money(profile.monthly_salary)
    if not start or as_of < start:
        return {"start": start, "commercial_service_days": 0, "service_days": 0, "vacation_days": Decimal("0"), "vacation_amount": Decimal("0"), "bonus_days": Decimal("0"), "bonus_amount": Decimal("0"), "seniority_days": Decimal("0"), "seniority_amount": Decimal("0")}
    service_days = (as_of - start).days + 1
    from ..core.payroll_calendar import commercial_days
    commercial_service_days = commercial_days(start, as_of)
    vacation_start = max(start, (profile.vacation_paid_through + timedelta(days=1)) if profile.vacation_paid_through else start)
    vacation_elapsed = max(0, (as_of - vacation_start).days + 1)
    from ..core.payroll_benefits import month_days
    vacation_days = month_days(vacation_start, as_of)
    bonus_start = max(start, (profile.bonus_paid_through + timedelta(days=1)) if profile.bonus_paid_through else start)
    bonus_elapsed = max(0, (as_of - bonus_start).days + 1)
    bonus_days = month_days(bonus_start,as_of)
    from ..core.payroll_benefits import seniority_entitlement
    seniority_days = seniority_entitlement(start,as_of)
    if profile.seniority_paid_through:
        seniority_days = max(Decimal(0),seniority_days-seniority_entitlement(start,profile.seniority_paid_through))
    return {"start": start, "commercial_service_days": commercial_service_days, "service_days": service_days, "vacation_days": vacation_days, "vacation_amount": _money(salary / 30 * vacation_days), "bonus_days": bonus_days, "bonus_amount": _money(salary / 30 * bonus_days), "seniority_days": seniority_days, "seniority_amount": _money(salary / 30 * seniority_days)}


@router.get("/payroll")
def payroll_home(request: Request, db: Session = Depends(get_db)):
    user = _browser_admin(request, db)
    employees = db.query(HREmployee).order_by(HREmployee.full_name).all()
    branches = db.query(Branch).filter(Branch.activo.is_(True)).order_by(Branch.name).all()
    profiles = {row.employee_id: row for row in db.query(PayrollEmployeeProfile).all()}
    deduction_types = db.query(PayrollDeductionType).filter(PayrollDeductionType.active.is_(True)).order_by(PayrollDeductionType.name).all()
    enabled_deductions = {
        (row.employee_id, row.deduction_type_id)
        for row in db.query(PayrollEmployeeDeductionSetting).filter(PayrollEmployeeDeductionSetting.enabled.is_(True)).all()
    }
    device_links = db.query(AttendanceDeviceUser).order_by(AttendanceDeviceUser.device_name).all()
    deductions = db.query(PayrollEmployeeDeduction).order_by(PayrollEmployeeDeduction.created_at.desc()).all()
    deduction_rows = []
    for item in deductions:
        schedule = _debt_schedule(db, item)
        deduction_rows.append({"item": item, **schedule})
    debt_reports = None
    if _linked_accounting():
        from ..core.payroll_debt_reports import build
        from . import web
        debt_reports = build(deduction_rows, web._user_scoped_branch_ids(db, user))
    periods = db.query(PayrollPeriod).order_by(PayrollPeriod.date_from.desc()).all()
    selected_period_id = request.query_params.get("period_id")
    selected_period = None
    if selected_period_id and selected_period_id.isdigit():
        selected_period = db.query(PayrollPeriod).filter(PayrollPeriod.id == int(selected_period_id)).first()
    if not selected_period and periods:
        selected_period = periods[0]
    auto_refresh_error = None
    if selected_period and selected_period.status != "CLOSED":
        _refreshed_count, auto_refresh_error = _calculate_period_records(db, selected_period)
    calculations = []
    eligible_profiles_count = 0
    employees_without_profile = 0
    if selected_period:
        calculations = (
            db.query(PayrollCalculation)
            .join(HREmployee, HREmployee.id == PayrollCalculation.employee_id)
            .filter(PayrollCalculation.period_id == selected_period.id)
            .order_by(PayrollCalculation.employee_id)
            .all()
        )
        eligible_profiles_count = (
            db.query(func.count(PayrollEmployeeProfile.id))
            .join(HREmployee)
            .filter(
                PayrollEmployeeProfile.active.is_(True),
                HREmployee.status == "ACTIVE",
                HREmployee.branch_id == selected_period.branch_id,
            )
            .scalar()
            or 0
        )
        employees_without_profile = (
            db.query(func.count(HREmployee.id))
            .outerjoin(PayrollEmployeeProfile, PayrollEmployeeProfile.employee_id == HREmployee.id)
            .filter(
                HREmployee.status == "ACTIVE",
                HREmployee.branch_id == selected_period.branch_id,
                PayrollEmployeeProfile.id.is_(None),
            )
            .scalar()
            or 0
        )
    deduction_overrides = {
        row.employee_deduction_id: row
        for row in db.query(PayrollDeductionOverride).filter(
            PayrollDeductionOverride.period_id == selected_period.id
        ).all()
    } if selected_period else {}
    period_deductions = {}
    if selected_period:
        for item in db.query(PayrollEmployeeDeduction).join(HREmployee).filter(
            HREmployee.branch_id == selected_period.branch_id,
            PayrollEmployeeDeduction.status.in_(["ACTIVE", "PAUSED"]),
            PayrollEmployeeDeduction.start_date <= selected_period.date_to,
        ).order_by(PayrollEmployeeDeduction.created_at).all():
            period_deductions.setdefault(item.employee_id, []).append(item)
    period_summary = None
    if selected_period:
        period_days = (selected_period.date_to - selected_period.date_from).days + 1
        cutoff = min(date.today(), selected_period.date_to)
        elapsed_days = max(0, min(period_days, (cutoff - selected_period.date_from).days + 1))
        period_summary = {
            "target_days": period_days,
            "elapsed_days": elapsed_days,
            "cutoff": cutoff,
            "base": sum((_money(row.base_pay) for row in calculations), Decimal("0")),
            "overtime_minutes": sum((row.overtime_minutes or 0 for row in calculations), 0),
            "overtime": sum((_money(row.overtime_pay) for row in calculations), Decimal("0")),
            "additions": sum((_money(row.additions_pay) + _money(row.holiday_pay) for row in calculations), Decimal("0")),
            "deductions": sum((_money(row.total_deductions) for row in calculations), Decimal("0")),
            "net": sum((_money(row.net_pay) for row in calculations), Decimal("0")),
            "projected_base": sum((_money(row.monthly_salary) / 2 for row in calculations), Decimal("0")),
        }
    kardex_employee_id = request.query_params.get("kardex_employee_id", "")
    kardex_calculation = None
    if calculations:
        if kardex_employee_id.isdigit():
            kardex_calculation = next(
                (row for row in calculations if row.employee_id == int(kardex_employee_id)),
                None,
            )
        kardex_calculation = kardex_calculation or calculations[0]
    kardex_rows, kardex_totals = _build_employee_kardex(
        db, selected_period, kardex_calculation
    ) if selected_period and kardex_calculation else ([], None)
    return request.app.state.templates.TemplateResponse(
        "payroll.html",
        {
            "request": request,
            "payroll_accounting": _linked_accounting(),
            "payroll_accounts": db.query(CuentaContable).filter_by(activo=True).order_by(CuentaContable.codigo).all() if _linked_accounting() else [],
            "payroll_accounting_config": db.get(PayrollAccountingSetting,1) if _linked_accounting() else None,
            "payroll_accounting_deduction_types": db.query(PayrollDeductionType).order_by(PayrollDeductionType.name).all() if _linked_accounting() else [],
            "payroll_journals": db.query(AccountingJournal).filter(AccountingJournal.active.is_(True),AccountingJournal.kind.in_(['CASH','BANK'])).all() if _linked_accounting() else [],
            "payroll_warehouses": db.query(Bodega).all() if _linked_accounting() else [],
            "user": user,
            "employees": employees,
            "next_employee_code": _next_employee_code(db),
            "branches": branches,
            "areas": db.query(HRArea).filter(HRArea.active.is_(True)).order_by(HRArea.name).all(),
            "positions": db.query(HRPosition).filter(HRPosition.active.is_(True)).order_by(HRPosition.name).all(),
            "profiles": profiles,
            "device_links": device_links,
            "deduction_types": deduction_types,
            "enabled_deductions": enabled_deductions,
            "deduction_rows": deduction_rows,
            "debt_reports": debt_reports,
            "periods": periods,
            "selected_period": selected_period,
            "calculations": calculations,
            "period_summary": period_summary,
            "kardex_calculation": kardex_calculation,
            "kardex_rows": kardex_rows,
            "kardex_totals": kardex_totals,
            "eligible_profiles_count": eligible_profiles_count,
            "employees_without_profile": employees_without_profile,
            "auto_refresh_error": auto_refresh_error,
            "deduction_overrides": deduction_overrides,
            "period_deductions": period_deductions,
            "holidays": db.query(PayrollHoliday).order_by(PayrollHoliday.holiday_date.desc()).limit(50).all(),
            "payments": db.query(PayrollPayment).order_by(PayrollPayment.created_at.desc()).limit(30).all(),
        },
    )


@router.post("/payroll/employees")
def create_payroll_employee(
    request: Request,
    identification: str = Form(""),
    full_name: str = Form(...),
    branch_id: int = Form(...),
    area_id: str = Form(""),
    position_id: str = Form(""),
    monthly_salary: Decimal = Form(..., gt=0),
    contract_start: str = Form(""),
    device_user_link_id: str = Form(""),
    db: Session = Depends(get_db),
):
    _browser_admin(request, db)
    if not db.query(Branch).filter(Branch.id == branch_id, Branch.activo.is_(True)).first():
        return RedirectResponse("/payroll?error=Sucursal+invalida", status_code=303)
    try:
        start_date = date.fromisoformat(contract_start) if contract_start.strip() else None
    except ValueError:
        return RedirectResponse("/payroll?error=Fecha+de+contrato+invalida", status_code=303)
    employee = HREmployee(
        employee_code=_next_employee_code(db),
        identification=identification.strip() or None,
        full_name=full_name.strip(),
        branch_id=branch_id,
        area_id=int(area_id) if area_id.isdigit() else None,
        position_id=int(position_id) if position_id.isdigit() else None,
        status="ACTIVE",
    )
    db.add(employee)
    try:
        db.flush()
        db.add(PayrollEmployeeProfile(employee_id=employee.id, monthly_salary=_money(monthly_salary), contract_start=start_date, pay_frequency="QUINCENAL"))
        if device_user_link_id.isdigit():
            link = db.query(AttendanceDeviceUser).filter(AttendanceDeviceUser.id == int(device_user_link_id)).first()
            if link:
                link.employee_id = employee.id
                db.query(AttendancePunch).filter(AttendancePunch.device_id == link.device_id, AttendancePunch.device_user_id == link.device_user_id).update({"employee_id": employee.id}, synchronize_session=False)
        db.commit()
    except IntegrityError:
        db.rollback()
        return RedirectResponse("/payroll?error=Codigo+o+cedula+del+empleado+duplicado", status_code=303)
    return RedirectResponse("/payroll?ok=Empleado+y+perfil+de+planilla+creados#profiles", status_code=303)


@router.post("/payroll/employees/{employee_id}/profile")
def save_employee_profile(
    employee_id: int,
    request: Request,
    monthly_salary: Decimal = Form(..., gt=0),
    contract_start: str = Form(""),
    device_user_link_id: str = Form(""),
    branch_id: str = Form(""),
    db: Session = Depends(get_db),
):
    _browser_admin(request, db)
    employee = db.query(HREmployee).filter(HREmployee.id == employee_id).first()
    if not employee:
        raise HTTPException(404, "Empleado no encontrado")
    profile = db.query(PayrollEmployeeProfile).filter(PayrollEmployeeProfile.employee_id == employee_id).first()
    if not profile:
        profile = PayrollEmployeeProfile(employee_id=employee_id)
        db.add(profile)
    payroll_ledger.lock(db)
    _check_accounting_branch(db,_browser_admin(request,db),employee)
    from ..models.payroll import PayrollBenefitAccrual
    if _linked_accounting():
        try:
            desired = date.fromisoformat(contract_start) if contract_start.strip() else None
        except ValueError:
            return RedirectResponse('/payroll?error=Fecha+de+contrato+invalida',status_code=303)
        if desired != (profile.contract_start or employee.hire_date):
            return RedirectResponse(f'/payroll/employees/{employee_id}/start-date?error=Usa+esta+correccion+para+comparar+y+recalcular+las+prestaciones',status_code=303)
    if _linked_accounting() and db.query(PayrollBenefitAccrual.id).filter_by(employee_id=employee_id).first():
        if branch_id.strip().isdigit() and int(branch_id)!=employee.branch_id:
            return RedirectResponse('/payroll?error=La+sucursal+del+trabajador+con+prestaciones+contabilizadas+requiere+regularizacion+contable',status_code=303)
    if not monthly_salary.is_finite() or monthly_salary<0:
        return RedirectResponse('/payroll?error=Salario+invalido',status_code=303)
    profile.monthly_salary = _money(monthly_salary)
    try:
        if not _linked_accounting():
            profile.contract_start = date.fromisoformat(contract_start) if contract_start.strip() else None
    except ValueError:
        return RedirectResponse("/payroll?error=Fecha+de+contrato+invalida", status_code=303)
    profile.pay_frequency = "QUINCENAL"
    if branch_id.strip().isdigit():
        employee.branch_id = int(branch_id)
    if device_user_link_id.strip().isdigit():
        link = db.query(AttendanceDeviceUser).filter(AttendanceDeviceUser.id == int(device_user_link_id)).first()
        if link:
            link.employee_id = employee_id
            db.query(AttendancePunch).filter(
                AttendancePunch.device_id == link.device_id,
                AttendancePunch.device_user_id == link.device_user_id,
            ).update({"employee_id": employee_id}, synchronize_session=False)
    db.commit()
    return RedirectResponse("/payroll?ok=Perfil+laboral+actualizado", status_code=303)


@router.post("/payroll/employees/{employee_id}/status")
def toggle_employee_status(employee_id: int, request: Request, db: Session = Depends(get_db)):
    _browser_admin(request, db)
    employee = db.query(HREmployee).filter(HREmployee.id == employee_id).first()
    if not employee:
        raise HTTPException(404, "Empleado no encontrado")

    activating = employee.status != "ACTIVE"
    employee.status = "ACTIVE" if activating else "INACTIVE"
    profile = db.query(PayrollEmployeeProfile).filter(
        PayrollEmployeeProfile.employee_id == employee.id
    ).first()
    if profile:
        profile.active = activating
    db.commit()
    action = "activado" if activating else "desactivado"
    message = quote_plus(f"Empleado {employee.full_name} {action} correctamente")
    return RedirectResponse(f"/payroll?ok={message}#profiles", status_code=303)


@router.post("/payroll/employees/{employee_id}/deduction-settings")
def save_employee_deduction_settings(
    employee_id: int,
    request: Request,
    enabled_type_ids: List[int] = Form(default=[]),
    db: Session = Depends(get_db),
):
    _browser_admin(request, db)
    if not db.query(HREmployee).filter(HREmployee.id == employee_id).first():
        raise HTTPException(404, "Empleado no encontrado")
    valid_ids = {
        row.id for row in db.query(PayrollDeductionType).filter(PayrollDeductionType.active.is_(True)).all()
    }
    selected = set(enabled_type_ids) & valid_ids
    existing = {
        row.deduction_type_id: row
        for row in db.query(PayrollEmployeeDeductionSetting).filter(
            PayrollEmployeeDeductionSetting.employee_id == employee_id
        ).all()
    }
    for type_id in valid_ids:
        setting = existing.get(type_id)
        if not setting:
            setting = PayrollEmployeeDeductionSetting(employee_id=employee_id, deduction_type_id=type_id)
            db.add(setting)
        setting.enabled = type_id in selected
    db.commit()
    return RedirectResponse("/payroll?ok=Aplicacion+de+deducciones+actualizada#profiles", status_code=303)


@router.post("/payroll/employees/branch")
def assign_employee_branch(request: Request, employee_id: int = Form(...), branch_id: int = Form(...), db: Session = Depends(get_db)):
    _browser_admin(request, db)
    employee = db.query(HREmployee).filter(HREmployee.id == employee_id).first()
    branch = db.query(Branch).filter(Branch.id == branch_id, Branch.activo.is_(True)).first()
    if not employee or not branch:
        return RedirectResponse("/payroll?error=Empleado+o+sucursal+invalida", status_code=303)
    employee.branch_id = branch.id
    db.commit()
    return RedirectResponse("/payroll?ok=Sucursal+del+empleado+actualizada#profiles", status_code=303)


@router.post("/payroll/deduction-types")
def create_deduction_type(request: Request, name: str = Form(...), category: str = Form("OTHER"), is_loan: Optional[str] = Form(None), db: Session = Depends(get_db)):
    _browser_admin(request, db)
    db.add(PayrollDeductionType(code=_unique_catalog_code(db, PayrollDeductionType, name), name=name.strip(), category=category, is_loan=is_loan == "on"))
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        return RedirectResponse("/payroll?error=Tipo+de+deduccion+duplicado", status_code=303)
    return RedirectResponse("/payroll?ok=Tipo+de+deduccion+creado", status_code=303)


@router.post("/payroll/deductions")
def create_employee_deduction(request: Request, employee_id: int = Form(...), deduction_type_id: int = Form(...), description: str = Form(...), original_amount: Decimal = Form(..., gt=0), installment_count: int = Form(..., ge=1, le=240), start_date: date = Form(...), depends_on_id: str = Form(""), notes: str = Form(""), db: Session = Depends(get_db)):
    user = _browser_admin(request, db)
    dependency = None
    if depends_on_id.isdigit():
        dependency = db.query(PayrollEmployeeDeduction).filter(
            PayrollEmployeeDeduction.id == int(depends_on_id),
            PayrollEmployeeDeduction.employee_id == employee_id,
        ).first()
        if not dependency:
            return RedirectResponse("/payroll?error=La+deuda+dependiente+debe+pertenecer+al+mismo+empleado#deductions", status_code=303)
    amount = _money(original_amount)
    installment = (amount / installment_count).quantize(MONEY, rounding=ROUND_HALF_UP)
    if dependency:
        dependency_end = _debt_schedule(db, dependency)["projected_end"]
        if dependency_end:
            start_date = _advance_pay_date(dependency_end)
    debt = PayrollEmployeeDeduction(employee_id=employee_id, deduction_type_id=deduction_type_id, description=description.strip(), original_amount=amount, installment_count=installment_count, installment_amount=installment, start_date=start_date, depends_on_id=dependency.id if dependency else None, notes=notes.strip() or None, updated_by=user.email)
    db.add(debt)
    db.flush()
    setting = db.query(PayrollEmployeeDeductionSetting).filter(
        PayrollEmployeeDeductionSetting.employee_id == employee_id,
        PayrollEmployeeDeductionSetting.deduction_type_id == deduction_type_id,
    ).first()
    if not setting:
        setting = PayrollEmployeeDeductionSetting(employee_id=employee_id, deduction_type_id=deduction_type_id)
        db.add(setting)
    setting.enabled = True
    _refresh_debt_in_draft_calculations(db, debt)
    db.commit()
    return RedirectResponse("/payroll?ok=Deuda+registrada+y+planificada#deductions", status_code=303)


def _valid_debt_dependency(db: Session, debt: PayrollEmployeeDeduction, dependency_id: Optional[int]) -> bool:
    if not dependency_id:
        return True
    current_id = dependency_id
    visited = {debt.id}
    while current_id:
        if current_id in visited:
            return False
        visited.add(current_id)
        row = db.query(PayrollEmployeeDeduction).filter(
            PayrollEmployeeDeduction.id == current_id,
            PayrollEmployeeDeduction.employee_id == debt.employee_id,
        ).first()
        if not row:
            return False
        current_id = row.depends_on_id
    return True


def _refresh_debt_in_draft_calculations(db: Session, debt: PayrollEmployeeDeduction) -> None:
    if _linked_accounting(): payroll_ledger.lock(db)
    paid, paid_installments = _debt_paid(db, debt.id)
    balance = max(Decimal("0"), _money(debt.original_amount) - paid)
    calculations = (
        db.query(PayrollCalculation)
        .join(PayrollPeriod, PayrollPeriod.id == PayrollCalculation.period_id)
        .filter(
            PayrollCalculation.employee_id == debt.employee_id,
            PayrollPeriod.status == "DRAFT",
        )
        .all()
    )
    dependency_ready = True
    if debt.depends_on_id:
        dependency = db.query(PayrollEmployeeDeduction).filter(PayrollEmployeeDeduction.id == debt.depends_on_id).first()
        if dependency:
            dependency_paid, _ = _debt_paid(db, dependency.id)
            dependency_ready = _money(dependency.original_amount) - dependency_paid <= 0
    for calculation in calculations:
        line = next((row for row in calculation.deduction_lines if row.employee_deduction_id == debt.id), None)
        period = calculation.period
        paused = debt.status == "PAUSED" and (not debt.paused_until or debt.paused_until > period.date_to)
        should_charge = balance > 0 and debt.status != "COMPLETED" and debt.start_date <= period.date_to and not paused and dependency_ready
        amount = min(_money(debt.installment_amount), balance) if should_charge else Decimal("0")
        if line:
            line.amount = amount
            line.installment_number = paid_installments + 1
        elif should_charge:
            calculation.deduction_lines.append(PayrollCalculationDeduction(employee_deduction_id=debt.id, amount=amount, installment_number=paid_installments + 1))
        _update_calculation_totals(db, calculation)


def _refresh_debt_tree(db: Session, debt: PayrollEmployeeDeduction, visited: Optional[set[int]] = None) -> None:
    """Recalculate a debt and every debt whose schedule depends on it."""
    visited = visited or set()
    if debt.id in visited:
        return
    visited.add(debt.id)
    _refresh_debt_in_draft_calculations(db, debt)
    children = db.query(PayrollEmployeeDeduction).filter(
        PayrollEmployeeDeduction.depends_on_id == debt.id
    ).all()
    for child in children:
        _refresh_debt_tree(db, child, visited)


@router.post("/payroll/deductions/{deduction_id}/edit")
def edit_employee_deduction(
    deduction_id: int,
    request: Request,
    deduction_type_id: int = Form(...),
    description: str = Form(...),
    remaining_amount: Decimal = Form(..., ge=0),
    future_installments: int = Form(..., ge=1, le=240),
    start_date: date = Form(...),
    depends_on_id: str = Form(""),
    notes: str = Form(""),
    db: Session = Depends(get_db),
):
    user = _browser_admin(request, db)
    debt = db.query(PayrollEmployeeDeduction).filter(PayrollEmployeeDeduction.id == deduction_id).first()
    if not debt:
        raise HTTPException(404, "Deuda no encontrada")
    deduction_type = db.query(PayrollDeductionType).filter(PayrollDeductionType.id == deduction_type_id).first()
    if not deduction_type:
        return RedirectResponse("/payroll?error=Tipo+de+deduccion+invalido#deductions", status_code=303)
    dependency_id = int(depends_on_id) if depends_on_id.isdigit() else None
    if not _valid_debt_dependency(db, debt, dependency_id):
        return RedirectResponse("/payroll?error=Dependencia+invalida+o+circular#deductions", status_code=303)
    dependency = db.query(PayrollEmployeeDeduction).filter(PayrollEmployeeDeduction.id == dependency_id).first() if dependency_id else None
    if dependency:
        dependency_end = _debt_schedule(db, dependency)["projected_end"]
        if dependency_end:
            start_date = _advance_pay_date(dependency_end)
    paid, paid_installments = _debt_paid(db, debt.id)
    balance = _money(remaining_amount)
    debt.deduction_type_id = deduction_type.id
    setting = db.query(PayrollEmployeeDeductionSetting).filter(
        PayrollEmployeeDeductionSetting.employee_id == debt.employee_id,
        PayrollEmployeeDeductionSetting.deduction_type_id == deduction_type.id,
    ).first()
    if not setting:
        setting = PayrollEmployeeDeductionSetting(
            employee_id=debt.employee_id,
            deduction_type_id=deduction_type.id,
        )
        db.add(setting)
    setting.enabled = True
    debt.description = description.strip()
    debt.original_amount = _money(paid + balance)
    debt.installment_count = paid_installments + future_installments
    debt.installment_amount = _money(balance / future_installments) if balance else MONEY
    debt.start_date = start_date
    debt.depends_on_id = dependency_id
    debt.notes = notes.strip() or None
    debt.updated_by = user.email
    debt.updated_at = datetime.utcnow()
    if balance <= 0:
        debt.status = "COMPLETED"
    elif debt.status == "COMPLETED":
        debt.status = "ACTIVE"
    _refresh_debt_tree(db, debt)
    db.commit()
    return RedirectResponse("/payroll?ok=Deuda+actualizada+conservando+los+pagos+aplicados#deductions", status_code=303)


@router.post("/payroll/deductions/{deduction_id}/status")
def update_employee_deduction_status(
    deduction_id: int,
    request: Request,
    action: str = Form(...),
    pause_reason: str = Form(""),
    paused_until: str = Form(""),
    db: Session = Depends(get_db),
):
    user = _browser_admin(request, db)
    debt = db.query(PayrollEmployeeDeduction).filter(PayrollEmployeeDeduction.id == deduction_id).first()
    if not debt:
        raise HTTPException(404, "Deuda no encontrada")
    if action == "pause":
        if len(pause_reason.strip()) < 2:
            return RedirectResponse("/payroll?error=Indique+el+motivo+de+la+pausa#deductions", status_code=303)
        try:
            resume_date = date.fromisoformat(paused_until) if paused_until.strip() else None
        except ValueError:
            return RedirectResponse("/payroll?error=Fecha+de+reanudacion+invalida#deductions", status_code=303)
        debt.status = "PAUSED"
        debt.paused_until = resume_date
        debt.pause_reason = pause_reason.strip()
        debt.paused_at = datetime.utcnow()
    elif action == "resume":
        debt.status = "ACTIVE"
        debt.paused_until = None
        debt.pause_reason = None
        debt.paused_at = None
    else:
        return RedirectResponse("/payroll?error=Accion+de+deuda+invalida#deductions", status_code=303)
    debt.updated_by = user.email
    debt.updated_at = datetime.utcnow()
    _refresh_debt_tree(db, debt)
    db.commit()
    return RedirectResponse("/payroll?ok=Calendario+de+cobro+actualizado#deductions", status_code=303)


@router.post("/payroll/deductions/{deduction_id}/delete")
def delete_employee_deduction(
    deduction_id: int,
    request: Request,
    db: Session = Depends(get_db),
):
    _browser_admin(request, db)
    debt = db.query(PayrollEmployeeDeduction).filter(PayrollEmployeeDeduction.id == deduction_id).first()
    if not debt:
        return RedirectResponse("/payroll?error=Deuda+no+encontrada#deductions", status_code=303)
    paid_amount, paid_installments = _debt_paid(db, debt.id)
    if paid_amount > 0 or paid_installments > 0:
        return RedirectResponse("/payroll?error=No+se+puede+eliminar+una+deuda+con+pagos+aplicados#deductions", status_code=303)
    if db.query(PayrollEmployeeDeduction.id).filter(PayrollEmployeeDeduction.depends_on_id == debt.id).first():
        return RedirectResponse("/payroll?error=Quite+primero+las+deudas+que+dependen+de+este+registro#deductions", status_code=303)

    calculation_ids = [
        row[0]
        for row in db.query(PayrollCalculationDeduction.calculation_id).filter(
            PayrollCalculationDeduction.employee_deduction_id == debt.id
        ).distinct().all()
    ]
    db.query(PayrollDeductionOverride).filter(
        PayrollDeductionOverride.employee_deduction_id == debt.id
    ).delete(synchronize_session=False)
    db.query(PayrollCalculationDeduction).filter(
        PayrollCalculationDeduction.employee_deduction_id == debt.id
    ).delete(synchronize_session=False)
    db.delete(debt)
    db.flush()
    for calculation in db.query(PayrollCalculation).filter(PayrollCalculation.id.in_(calculation_ids)).all() if calculation_ids else []:
        _update_calculation_totals(db, calculation)
    db.commit()
    return RedirectResponse("/payroll?ok=Deuda+eliminada+sin+afectar+pagos#deductions", status_code=303)


@router.post("/payroll/periods")
def create_period(request: Request, branch_id: int = Form(...), date_from: date = Form(...), date_to: date = Form(...), pay_date: date = Form(...), db: Session = Depends(get_db)):
    _browser_admin(request, db)
    if date_to < date_from or (date_to - date_from).days + 1 > 16:
        return RedirectResponse("/payroll?error=El+periodo+debe+tener+entre+1+y+16+dias", status_code=303)
    branch = db.query(Branch).filter(Branch.id == branch_id, Branch.activo.is_(True)).first()
    if not branch:
        return RedirectResponse("/payroll?error=Sucursal+invalida", status_code=303)
    code = f"{branch.code}-{date_from:%Y%m%d}-{date_to:%Y%m%d}"
    db.add(PayrollPeriod(code=code, branch_id=branch.id, date_from=date_from, date_to=date_to, pay_date=pay_date))
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        return RedirectResponse("/payroll?error=Periodo+duplicado", status_code=303)
    return RedirectResponse("/payroll?ok=Periodo+quincenal+creado", status_code=303)


@router.post("/payroll/holidays")
def create_holiday(request: Request, branch_id: int = Form(...), holiday_date: date = Form(...), name: str = Form(...), period_id: str = Form(""), db: Session = Depends(get_db)):
    _browser_admin(request, db)
    branch = db.query(Branch).filter(Branch.id == branch_id, Branch.activo.is_(True)).first()
    if not branch:
        return RedirectResponse("/payroll?error=Sucursal+no+valida#holidays", status_code=303)
    selected_period_id = int(period_id) if period_id.isdigit() else None
    if selected_period_id:
        selected_period = db.query(PayrollPeriod).filter(PayrollPeriod.id == selected_period_id).first()
        if not selected_period or selected_period.status == "CLOSED":
            return RedirectResponse("/payroll?error=El+periodo+seleccionado+no+esta+abierto#holidays", status_code=303)
        if not selected_period.date_from <= holiday_date <= selected_period.date_to:
            return RedirectResponse("/payroll?error=El+feriado+no+pertenece+al+periodo+seleccionado#holidays", status_code=303)
        if selected_period.branch_id != branch_id:
            return RedirectResponse("/payroll?error=El+periodo+no+pertenece+a+la+sucursal+seleccionada#holidays", status_code=303)
    db.add(PayrollHoliday(branch_id=branch_id, holiday_date=holiday_date, name=name.strip(), period_id=selected_period_id, paid=True, worked_as_overtime=True))
    try:
        db.flush()
    except IntegrityError:
        db.rollback()
        return RedirectResponse("/payroll?error=El+feriado+ya+existe+en+esta+sucursal#holidays", status_code=303)
    affected_periods_query = db.query(PayrollPeriod).filter(
        PayrollPeriod.status != "CLOSED",
        PayrollPeriod.branch_id == branch_id,
        PayrollPeriod.date_from <= holiday_date,
        PayrollPeriod.date_to >= holiday_date,
    )
    if selected_period_id:
        affected_periods_query = affected_periods_query.filter(PayrollPeriod.id == selected_period_id)
    affected_periods = affected_periods_query.all()
    recalculated = 0
    for affected_period in affected_periods:
        count, error = _calculate_period_records(db, affected_period)
        if not error:
            recalculated += count
    db.commit()
    message = quote_plus(f"Feriado registrado y planilla recalculada para {recalculated} empleado(s)")
    return RedirectResponse(f"/payroll?ok={message}#holidays", status_code=303)


@router.post("/payroll/holidays/{holiday_id}/delete")
def delete_holiday(holiday_id: int, request: Request, db: Session = Depends(get_db)):
    _browser_admin(request, db)
    holiday = db.query(PayrollHoliday).filter(PayrollHoliday.id == holiday_id).first()
    if not holiday:
        return RedirectResponse("/payroll?error=Feriado+no+encontrado#holidays", status_code=303)

    affected_periods_query = db.query(PayrollPeriod)
    if holiday.period_id:
        affected_periods_query = affected_periods_query.filter(PayrollPeriod.id == holiday.period_id)
    else:
        affected_periods_query = affected_periods_query.filter(
            PayrollPeriod.date_from <= holiday.holiday_date,
            PayrollPeriod.date_to >= holiday.holiday_date,
        )
        if holiday.branch_id:
            affected_periods_query = affected_periods_query.filter(PayrollPeriod.branch_id == holiday.branch_id)
    affected_periods = affected_periods_query.all()
    if any(period.status == "CLOSED" for period in affected_periods):
        return RedirectResponse(
            "/payroll?error=No+se+puede+eliminar+un+feriado+aplicado+a+una+planilla+cerrada#holidays",
            status_code=303,
        )

    open_periods = [period for period in affected_periods if period.status != "CLOSED"]
    db.delete(holiday)
    db.flush()
    if open_periods:
        for period in open_periods:
            _calculate_period_records(db, period)
    else:
        db.commit()
    return RedirectResponse(
        "/payroll?ok=Feriado+eliminado+y+planilla+recalculada#holidays",
        status_code=303,
    )


def _employee_time(db: Session, employee_id: int, period: PayrollPeriod, policy: AttendancePolicySetting, holidays: dict, include_details: bool = False, absence_snapshot=None):
    branch = period.branch
    if not branch:
        employee = db.query(HREmployee).filter(HREmployee.id == employee_id).first()
        branch = employee.branch if employee else None
    branch_identity = f"{branch.code} {branch.name}".lower() if branch else ""
    is_esteli_employee = "estel" in branch_identity
    start = datetime.combine(period.date_from, time.min)
    end = datetime.combine(period.date_to + timedelta(days=1), time.min)
    punches = db.query(AttendancePunch).filter(AttendancePunch.employee_id == employee_id, AttendancePunch.occurred_at >= start, AttendancePunch.occurred_at < end).order_by(AttendancePunch.occurred_at).all()
    by_date = {}
    for punch in punches:
        by_date.setdefault(punch.occurred_at.date(), []).append(punch)
    day_overrides = {
        row.work_date: row
        for row in db.query(AttendanceDayOverride).filter(
            AttendanceDayOverride.employee_id == employee_id,
            AttendanceDayOverride.work_date >= period.date_from,
            AttendanceDayOverride.work_date <= period.date_to,
        ).all()
    }
    overtime_minutes = 0
    holiday_days = 0
    late_minutes = 0
    details = []
    from ..core.payroll_benefits import rest_dates
    vacation_dates=rest_dates(db,employee_id,period.date_from,period.date_to) if _linked_accounting() else set()
    for day, marks in by_date.items():
        if day in vacation_dates:continue
        day_override = day_overrides.get(day)
        entry, exit_at = _attendance_day_bounds(marks)
        day_late_minutes = 0
        day_overtime_minutes = 0
        day_early_overtime_minutes = 0
        day_late_overtime_minutes = 0
        day_holiday_worked = False
        if entry and day.weekday() <= 5 and day not in holidays and not (day_override and (day_override.waive_lateness or day_override.full_day_justified)):
            expected_entry = datetime.combine(day, policy.weekday_start)
            entry_delay = max(0, int((entry - expected_entry).total_seconds() // 60))
            if entry_delay > int(policy.entry_grace_minutes or 0):
                justified_minutes = int(day_override.justified_minutes or 0) if day_override else 0
                day_late_minutes = max(0, entry_delay - justified_minutes)
                late_minutes += day_late_minutes
        manual_marks = []
        for mark in marks:
            if not str(mark.work_code or "").startswith("MANUAL_"):
                continue
            payload = {}
            try:
                payload = json.loads(mark.raw_payload or "{}")
            except (TypeError, ValueError, json.JSONDecodeError):
                payload = {}
            manual_marks.append({
                "type": "Entrada" if mark.work_code == "MANUAL_ENTRY" else "Salida",
                "time": mark.occurred_at,
                "reason": payload.get("reason") or "Sin motivo especificado",
                "created_by": payload.get("created_by") or "Usuario no identificado",
            })
        if not entry or not exit_at:
            # Durante el feriado vigente se muestra una proyección desde la
            # primera entrada. Así la planilla anticipa el pago sin concederlo
            # a quien todavía no se presentó.
            projected_holiday = bool(entry and day == date.today() and day in holidays and holidays[day].worked_as_overtime)
            if projected_holiday:
                holiday_days += 1
            details.append({"date": day, "entry": entry, "exit": exit_at, "punch_count": len(marks), "late_minutes": day_late_minutes, "overtime_minutes": 0, "early_overtime_minutes": 0, "late_overtime_minutes": 0, "holiday_worked": projected_holiday, "holiday_projected": projected_holiday, "override": day_override, "manual_marks": manual_marks})
            continue
        gross = max(0, int((exit_at - entry).total_seconds() // 60))
        worked = max(0, gross - (policy.break_minutes if gross >= policy.break_after_minutes else 0))
        if day in holidays and holidays[day].worked_as_overtime and worked > 0:
            day_holiday_worked = True
            holiday_days += 1
        # El feriado es un día adicional independiente. Las horas extra siguen
        # usando el corte normal del día y nunca incluyen toda la jornada.
        if day.weekday() == 6 and policy.sunday_all_day_overtime:
            if not (day_override and day_override.exclude_overtime):
                day_overtime_minutes = worked
        elif day.weekday() == 5:
            cutoff = datetime.combine(day, policy.saturday_overtime_start)
            candidate = max(0, int((exit_at - max(entry, cutoff)).total_seconds() // 60))
            if candidate > int(policy.saturday_overtime_grace_minutes or 0) and not (day_override and day_override.exclude_overtime):
                day_late_overtime_minutes = candidate
                day_overtime_minutes += candidate
        else:
            cutoff = datetime.combine(day, policy.weekday_overtime_start)
            candidate = max(0, int((exit_at - max(entry, cutoff)).total_seconds() // 60))
            if candidate > int(policy.weekday_overtime_grace_minutes or 0) and not (day_override and day_override.exclude_overtime):
                day_late_overtime_minutes = candidate
                day_overtime_minutes += candidate
        if day.weekday() <= 5 and day_override and day_override.authorize_early_overtime and not day_override.exclude_overtime:
            expected_entry = datetime.combine(day, policy.weekday_start)
            day_early_overtime_minutes = max(0, int((expected_entry - entry).total_seconds() // 60))
            day_overtime_minutes += day_early_overtime_minutes
        overtime_minutes += day_overtime_minutes
        details.append({"date": day, "entry": entry, "exit": exit_at, "punch_count": len(marks), "late_minutes": day_late_minutes, "overtime_minutes": day_overtime_minutes, "early_overtime_minutes": day_early_overtime_minutes, "late_overtime_minutes": day_late_overtime_minutes, "holiday_worked": day_holiday_worked, "holiday_projected": False, "override": day_override, "manual_marks": manual_marks})
    # Estelí opera sin reloj biométrico: sus jornadas hábiles se reconocen
    # automáticamente. El feriado debe seguir esa misma regla para no quedar
    # en C$0.00 únicamente por carecer de marcadas físicas.
    if is_esteli_employee:
        cutoff = min(date.today(), period.date_to)
        for holiday_date, holiday in holidays.items():
            if holiday_date in vacation_dates or holiday_date in by_date or holiday_date > cutoff or holiday_date.weekday() == 6:
                continue
            holiday_days += 1
            details.append({
                "date": holiday_date,
                "entry": None,
                "exit": None,
                "punch_count": 0,
                "late_minutes": 0,
                "overtime_minutes": 0,
                "early_overtime_minutes": 0,
                "late_overtime_minutes": 0,
                "holiday_worked": True,
                "holiday_projected": holiday_date == date.today(),
                "holiday_auto": True,
                "override": day_overrides.get(holiday_date),
                "manual_marks": [],
            })
    if _linked_accounting():
        from ..core.attendance_absences import missing_minutes
        from ..core.utils import local_now_naive
        employee = db.get(HREmployee, employee_id)
        profile = db.query(PayrollEmployeeProfile).filter_by(employee_id=employee_id).first()
        employee_start = contract_renewals.payroll_start(db, profile, period.date_to) if profile else (employee.hire_date if employee else None)
        employee_end = employee.termination_date if employee else None
        if absence_snapshot is None:
            missing = []
            if period.status != "CLOSED":
                day = period.date_from
                now = local_now_naive()
                while day <= period.date_to:
                    minutes = missing_minutes(day, now=now, policy=policy, branch=branch,
                        employee_start=employee_start, employee_end=employee_end, has_punches=day in by_date,
                        holiday=day in holidays, vacation=day in vacation_dates, override=day_overrides.get(day))
                    if minutes: missing.append({"date": day.isoformat(), "minutes": minutes})
                    day += timedelta(days=1)
        else:
            # Only use absences saved with this calculation; old closed periods stay unchanged.
            missing = absence_snapshot
        for absent in missing:
            day = date.fromisoformat(absent["date"])
            minutes = int(absent["minutes"])
            if day in by_date or not (period.date_from <= day <= period.date_to) or minutes <= 0:
                continue
            late_minutes += minutes
            details.append({"date": day, "entry": None, "exit": None, "punch_count": 0,
                "late_minutes": minutes, "absence_minutes": minutes, "overtime_minutes": 0,
                "early_overtime_minutes": 0, "late_overtime_minutes": 0, "holiday_worked": False,
                "holiday_projected": False, "override": day_overrides.get(day), "manual_marks": []})
        details.sort(key=lambda row: row["date"])
    result = (len(by_date), overtime_minutes, holiday_days, late_minutes)
    return (*result, details) if include_details else result


def _build_employee_kardex(db: Session, period: PayrollPeriod, calculation: PayrollCalculation):
    """Construye un mayor legible y conciliado con el neto de la planilla."""
    policy = db.query(AttendancePolicySetting).first()
    if not policy:
        return [], None
    holidays = {
        row.holiday_date: row
        for row in db.query(PayrollHoliday).filter(
            PayrollHoliday.holiday_date >= period.date_from,
            PayrollHoliday.holiday_date <= period.date_to,
            or_(PayrollHoliday.period_id.is_(None), PayrollHoliday.period_id == period.id),
            or_(PayrollHoliday.branch_id.is_(None), PayrollHoliday.branch_id == period.branch_id),
            PayrollHoliday.paid.is_(True),
        ).all()
    }
    profile = db.query(PayrollEmployeeProfile).filter(
        PayrollEmployeeProfile.employee_id == calculation.employee_id
    ).first()
    salary = _money(calculation.monthly_salary)
    hourly = salary / Decimal("240")
    _days, _extra, _holiday, _late, attendance_details = _employee_time(
        db, calculation.employee_id, period, policy, holidays, include_details=True,
        absence_snapshot=json.loads(calculation.absence_snapshot_json or "[]")
    )
    attendance_by_date = {row["date"]: row for row in attendance_details}
    employee = calculation.employee
    branch_identity = f"{employee.branch.code} {employee.branch.name}".lower() if employee.branch else ""
    is_esteli_employee = "estel" in branch_identity
    cutoff = min(date.today(), period.date_to)
    start = period.date_from
    if profile:
        employee_start = contract_renewals.payroll_start(db, profile, period.date_to)
        if employee_start:
            start = max(start, employee_start)

    rows = [{
        "date": start,
        "order": 0,
        "type": "BASE",
        "concept": "Salario base acumulado",
        "detail": f"{calculation.days_worked} día(s) reconocidos en el período",
        "entry": None,
        "exit": None,
        "credit": _money(calculation.base_pay),
        "debit": Decimal("0"),
    }]
    current = start
    computed_overtime = Decimal("0")
    computed_holiday = Decimal("0")
    computed_late = Decimal("0")
    manual_punches = 0
    sundays_worked = 0
    while current <= cutoff:
        detail = attendance_by_date.get(current)
        overtime_minutes = int(detail["overtime_minutes"] or 0) if detail else 0
        early_overtime_minutes = int(detail.get("early_overtime_minutes", 0) or 0) if detail else 0
        other_overtime_minutes = max(0, overtime_minutes - early_overtime_minutes)
        late_minutes = int(detail["late_minutes"] or 0) if detail else 0
        overtime_value = _money((Decimal(overtime_minutes) / 60) * hourly * 2)
        early_overtime_value = _money((Decimal(early_overtime_minutes) / 60) * hourly * 2)
        other_overtime_value = _money(overtime_value - early_overtime_value)
        late_value = _money((Decimal(late_minutes) / 60) * hourly)
        computed_late += late_value
        holiday = holidays.get(current)
        holiday_worked = bool(detail["holiday_worked"]) if detail else False
        holiday_projected = bool(detail.get("holiday_projected")) if detail else False
        holiday_value = _money(salary / Decimal("30")) if holiday_worked else Decimal("0")
        computed_overtime += overtime_value
        computed_holiday += holiday_value
        manual_punches += len(detail.get("manual_marks", [])) if detail else 0
        if current.weekday() == 6 and overtime_minutes:
            sundays_worked += 1
        notes = []
        if detail and detail.get("absence_minutes"):
            notes.append("Ausencia sin entrada ni salida · jornada laboral terminada")
        elif detail and detail.get("holiday_auto"):
            notes.append("Jornada completa automática · Estelí sin reloj")
        elif detail and not detail["entry"]:
            notes.append("Entrada pendiente")
        elif detail and detail["exit"] is None:
            notes.append("Salida pendiente")
        elif not detail:
            notes.append(
                "Domingo / descanso automático"
                if current.weekday() == 6
                else "Jornada completa automática · Estelí sin reloj"
                if is_esteli_employee
                else "Sin marcadas"
            )
        is_sunday = current.weekday() == 6
        if is_sunday:
            notes.append(
                "Domingo trabajado: tiene derecho a tiempo extra por toda la jornada neta"
                if detail and detail["entry"] and detail["exit"] and overtime_minutes
                else "Domingo sin jornada completa marcada: no genera tiempo extra"
            )
        rows.append({
            "date": current,
            "order": 1,
            "type": "AUSENCIA" if detail and detail.get("absence_minutes") else "DOMINGO" if is_sunday else "AUTOMÁTICA" if not detail and is_esteli_employee else "ASISTENCIA",
            "concept": "Jornada y marcadas",
            "detail": " · ".join(notes) or "Jornada sin incidencias",
            "entry": detail["entry"] if detail else None,
            "exit": detail["exit"] if detail else None,
            "credit": Decimal("0"),
            "debit": Decimal("0"),
        })
        for index, manual_mark in enumerate(detail.get("manual_marks", []) if detail else []):
            rows.append({
                "date": current, "order": 10 + index, "type": "MANUAL",
                "concept": f"Marcada manual de {manual_mark['type'].lower()}",
                "detail": f"{manual_mark['reason']} · registrada por {manual_mark['created_by']}",
                "entry": manual_mark["time"] if manual_mark["type"] == "Entrada" else None,
                "exit": manual_mark["time"] if manual_mark["type"] == "Salida" else None,
                "credit": Decimal("0"), "debit": Decimal("0"),
            })
        if early_overtime_minutes:
            rows.append({
                "date": current, "order": 19, "type": "EXTRA ENTRADA",
                "concept": "Tiempo anterior a la hora de entrada autorizado manualmente",
                "detail": f"{early_overtime_minutes} min ({Decimal(early_overtime_minutes) / Decimal('60'):.2f} h) × hora doble C$ {_format_money(hourly * 2)} · {detail['override'].early_overtime_note or 'Autorización administrativa'}",
                "entry": detail["entry"], "exit": None, "credit": early_overtime_value, "debit": Decimal("0"),
            })
        if other_overtime_minutes:
            rows.append({
                "date": current, "order": 20, "type": "HORA EXTRA",
                "concept": "Tiempo extra dominical" if is_sunday else "Tiempo extra después del corte",
                "detail": f"{other_overtime_minutes} min ({Decimal(other_overtime_minutes) / Decimal('60'):.2f} h) × valor de hora doble C$ {_format_money(hourly * 2)}",
                "entry": None, "exit": None, "credit": other_overtime_value, "debit": Decimal("0"),
            })
        elif is_sunday:
            rows.append({
                "date": current, "order": 20, "type": "SIN EXTRA", "concept": "Evaluación de domingo",
                "detail": "No hay entrada y salida válidas que sustenten el pago de tiempo extra dominical",
                "entry": None, "exit": None, "credit": Decimal("0"), "debit": Decimal("0"),
            })
        if holiday:
            rows.append({
                "date": current, "order": 30, "type": "FERIADO",
                "concept": holiday.name,
                "detail": "Feriado reconocido automáticamente para Estelí · sucursal sin reloj" if detail and detail.get("holiday_auto") else "Pago provisional por entrada registrada hoy; quedará sustentado al completar la jornada" if holiday_projected else "Feriado trabajado: corresponde un día adicional de salario" if holiday_worked else "Sin entrada y salida válidas: no corresponde suplemento de feriado",
                "entry": None, "exit": None, "credit": holiday_value, "debit": Decimal("0"),
            })
        if late_minutes:
            rows.append({
                "date": current, "order": 40, "type": "AUSENCIA" if detail and detail.get("absence_minutes") else "TARDANZA", "concept": "Jornada no asistida descontable" if detail and detail.get("absence_minutes") else "Tiempo tardío descontable",
                "detail": f"{late_minutes} min × valor de hora ordinaria C$ {_format_money(hourly)}",
                "entry": None, "exit": None, "credit": Decimal("0"), "debit": late_value,
            })
        daily_credit = _money(overtime_value + holiday_value)
        if daily_credit or late_value:
            rows.append({
                "date": current, "order": 90, "type": "TOTAL DÍA", "concept": "Subtotal de incidencias del día",
                "detail": f"Ingresos C$ {_format_money(daily_credit)} · deducciones C$ {_format_money(late_value)} · resultado C$ {_format_money(daily_credit - late_value)}",
                "entry": None, "exit": None, "credit": Decimal("0"), "debit": Decimal("0"),
            })
        current += timedelta(days=1)

    lateness_difference = _money(_money(calculation.late_deduction) - computed_late)
    if _linked_accounting() and lateness_difference:
        rows.append({"date": cutoff, "order": 91, "type": "CONCILIACIÓN", "concept": "Conciliación con deducción de tiempo calculada",
            "detail": "Diferencia de redondeo o incidencias respecto al cálculo guardado de planilla", "entry": None, "exit": None,
            "credit": max(Decimal("0"), -lateness_difference), "debit": max(Decimal("0"), lateness_difference)})

    overtime_difference = _money(_money(calculation.overtime_pay) - computed_overtime)
    if overtime_difference:
        rows.append({"date": cutoff, "order": 2, "type": "AJUSTE", "concept": "Corrección consolidada de horas extra", "detail": "Ajuste manual aplicado al período", "entry": None, "exit": None, "credit": max(Decimal("0"), overtime_difference), "debit": max(Decimal("0"), -overtime_difference)})

    adjustments = db.query(PayrollAdjustment).filter(
        PayrollAdjustment.period_id == period.id,
        PayrollAdjustment.employee_id == calculation.employee_id,
        PayrollAdjustment.active.is_(True),
        PayrollAdjustment.adjustment_type.in_(["ADDITION", "DEDUCTION"]),
    ).order_by(PayrollAdjustment.created_at, PayrollAdjustment.id).all()
    for adjustment in adjustments:
        is_addition = adjustment.adjustment_type == "ADDITION"
        rows.append({"date": adjustment.created_at.date(), "order": 3, "type": "ADICIÓN" if is_addition else "DEDUCCIÓN", "concept": adjustment.description, "detail": "Movimiento manual de planilla", "entry": None, "exit": None, "credit": _money(adjustment.amount) if is_addition else Decimal("0"), "debit": _money(adjustment.amount) if not is_addition else Decimal("0")})

    for line in calculation.deduction_lines:
        debt = line.employee_deduction
        rows.append({"date": period.pay_date, "order": 4, "type": "DEDUCCIÓN", "concept": debt.deduction_type.name if debt and debt.deduction_type else "Deducción planificada", "detail": f"{debt.description} · cuota {line.installment_number}" if debt else f"Cuota {line.installment_number}", "entry": None, "exit": None, "credit": Decimal("0"), "debit": _money(line.amount)})

    rows.sort(key=lambda row: (row["date"], row["order"]))
    balance = Decimal("0")
    for row in rows:
        balance = _money(balance + row["credit"] - row["debit"])
        row["balance"] = balance
    credits = _money(sum((row["credit"] for row in rows), Decimal("0")))
    debits = _money(sum((row["debit"] for row in rows), Decimal("0")))
    return rows, {
        "credits": credits,
        "debits": debits,
        "balance": _money(credits - debits),
        "expected": _money(calculation.net_pay),
        "difference": _money(credits - debits - _money(calculation.net_pay)),
        "overtime_minutes": sum((int(row["overtime_minutes"] or 0) for row in attendance_details), 0),
        "overtime_value": computed_overtime,
        "holiday_days": sum((1 for row in attendance_details if row["holiday_worked"])),
        "holiday_value": computed_holiday,
        "manual_punches": manual_punches,
        "sundays_worked": sundays_worked,
    }


def _calculate_period_records(db: Session, period: PayrollPeriod, *, employee_id=None, commit=True) -> tuple[int, Optional[str]]:
    """Actualiza el acumulado de una planilla abierta al corte del día actual."""
    if _linked_accounting():
        payroll_ledger.lock(db)
        db.refresh(period,with_for_update=True)
        if period.status=='CLOSED':return 0,'La planilla ya está cerrada y no se recalcula'
    policy = db.query(AttendancePolicySetting).first()
    if not policy:
        return 0, "Configure primero la política de marcadas"
    holidays = {
        row.holiday_date: row
        for row in db.query(PayrollHoliday).filter(
            PayrollHoliday.holiday_date >= period.date_from,
            PayrollHoliday.holiday_date <= period.date_to,
            # Un feriado sin período aplica por fecha. Si fue asignado, solamente
            # puede afectar la planilla elegida por el usuario.
            or_(PayrollHoliday.period_id.is_(None), PayrollHoliday.period_id == period.id),
            or_(PayrollHoliday.branch_id.is_(None), PayrollHoliday.branch_id == period.branch_id),
            PayrollHoliday.paid.is_(True),
        ).all()
    }
    profiles_query = db.query(PayrollEmployeeProfile).join(HREmployee).filter(
        PayrollEmployeeProfile.active.is_(True),
        HREmployee.status == "ACTIVE",
    )
    if period.branch_id:
        profiles_query = profiles_query.filter(HREmployee.branch_id == period.branch_id)
    if employee_id is not None:
        profiles_query = profiles_query.filter(PayrollEmployeeProfile.employee_id == employee_id)
    profiles = profiles_query.all()
    if not profiles:
        branch_name = period.branch.name if period.branch else "seleccionada"
        return 0, f"No hay empleados activos con salario y perfil asignados a la sucursal {branch_name}"
    for profile in profiles:
        salary = _money(profile.monthly_salary)
        hourly = salary / Decimal("240")
        _attendance_days, overtime_minutes, holiday_days, late_minutes, time_details = _employee_time(db, profile.employee_id, period, policy, holidays, include_details=True)
        overtime_pay = _money((Decimal(overtime_minutes) / 60) * hourly * 2)
        from . import web
        cutoff = min(web.local_today() if _linked_accounting() else date.today(), period.date_to)
        employment_start = period.date_from
        employee_start = contract_renewals.payroll_start(db, profile, period.date_to)
        if employee_start:
            employment_start = max(employment_start, employee_start)
        # El día ordinario ya forma parte del salario base. El suplemento se
        # genera únicamente con entrada y salida válidas en el feriado.
        holiday_pay = _money((salary / Decimal("30")) * Decimal(holiday_days))
        late_deduction = _money((Decimal(late_minutes) / 60) * hourly)
        calc = db.query(PayrollCalculation).filter(PayrollCalculation.period_id == period.id, PayrollCalculation.employee_id == profile.employee_id).first()
        if not calc:
            calc = PayrollCalculation(period_id=period.id, employee_id=profile.employee_id, monthly_salary=salary, base_pay=0, gross_pay=0, net_pay=0)
            db.add(calc)
            db.flush()
        else:
            calc.deduction_lines.clear()
            db.flush()
        total_deductions = late_deduction
        enabled_type_ids = {
            row.deduction_type_id
            for row in db.query(PayrollEmployeeDeductionSetting).filter(
                PayrollEmployeeDeductionSetting.employee_id == profile.employee_id,
                PayrollEmployeeDeductionSetting.enabled.is_(True),
            ).all()
        }
        active_deductions = db.query(PayrollEmployeeDeduction).filter(
            PayrollEmployeeDeduction.employee_id == profile.employee_id,
            PayrollEmployeeDeduction.deduction_type_id.in_(enabled_type_ids),
            PayrollEmployeeDeduction.status.in_(["ACTIVE", "PAUSED"]),
            PayrollEmployeeDeduction.start_date <= period.date_to,
        ).all() if enabled_type_ids else []
        overrides = {
            row.employee_deduction_id: row
            for row in db.query(PayrollDeductionOverride).filter(
                PayrollDeductionOverride.period_id == period.id,
                PayrollDeductionOverride.employee_deduction_id.in_([row.id for row in active_deductions]),
            ).all()
        } if active_deductions else {}
        for deduction in active_deductions:
            paid_amount, applied_count = _debt_paid(db, deduction.id)
            remaining = max(Decimal("0"), _money(deduction.original_amount) - paid_amount)
            if remaining <= 0:
                deduction.status = "COMPLETED"
                continue
            if deduction.status == "PAUSED":
                if not deduction.paused_until or deduction.paused_until > period.date_to:
                    continue
                deduction.status = "ACTIVE"
                deduction.paused_until = None
                deduction.pause_reason = None
                deduction.paused_at = None
            if deduction.depends_on_id:
                dependency = db.query(PayrollEmployeeDeduction).filter(
                    PayrollEmployeeDeduction.id == deduction.depends_on_id
                ).first()
                if dependency:
                    dependency_paid, _ = _debt_paid(db, dependency.id)
                    if max(Decimal("0"), _money(dependency.original_amount) - dependency_paid) > 0:
                        continue
            override = overrides.get(deduction.id)
            if override and not override.apply_charge:
                continue
            amount = min(_money(deduction.installment_amount), remaining)
            if override and override.override_amount is not None:
                amount = min(_money(override.override_amount), remaining)
            calc.deduction_lines.append(PayrollCalculationDeduction(employee_deduction_id=deduction.id, amount=amount, installment_number=applied_count + 1))
            total_deductions += amount
        adjustments = db.query(PayrollAdjustment).filter(PayrollAdjustment.period_id == period.id, PayrollAdjustment.employee_id == profile.employee_id, PayrollAdjustment.active.is_(True)).order_by(PayrollAdjustment.created_at, PayrollAdjustment.id).all()
        additions = _money(sum((row.amount for row in adjustments if row.adjustment_type == "ADDITION"), Decimal("0")))
        manual_deductions = _money(sum((row.amount for row in adjustments if row.adjustment_type == "DEDUCTION"), Decimal("0")))
        manual_days_row = next((row for row in reversed(adjustments) if row.adjustment_type == "WORKED_DAYS" and row.worked_days is not None), None)
        manual_overtime = next((row.worked_days for row in reversed(adjustments) if row.adjustment_type == "OVERTIME_MINUTES" and row.worked_days is not None), None)
        if manual_overtime is not None:
            overtime_minutes = max(0, manual_overtime)
            overtime_pay = _money((Decimal(overtime_minutes) / 60) * hourly * 2)
        target_days = (period.date_to - period.date_from).days + 1
        accrued_salary_days = max(0, (cutoff - employment_start).days + 1)
        if _linked_accounting():
            target_days = payroll_salary_days.payable_days(period)
            accrued_salary_days = payroll_salary_days.payable_days(period, employment_start, cutoff)
        corrected_days = None
        if manual_days_row is not None:
            correction_date = max(period.date_from, manual_days_row.created_at.date())
            days_after_correction = max(0, (cutoff - correction_date).days)
            # Una corrección histórica nunca debe dejar congelado el acumulado
            # por debajo de los días salariales ya reconocidos del período.
            corrected_days = max(
                accrued_salary_days,
                manual_days_row.worked_days + days_after_correction,
            )
        payable_days = max(0, min(target_days, corrected_days if corrected_days is not None else accrued_salary_days))
        base = _money((salary / Decimal("30")) * Decimal(payable_days))
        gross = _money(base + overtime_pay + holiday_pay + additions)
        calc.monthly_salary, calc.base_pay, calc.days_worked = salary, base, payable_days
        calc.overtime_minutes, calc.overtime_pay, calc.holiday_pay = overtime_minutes, overtime_pay, holiday_pay
        calc.late_minutes, calc.late_deduction = late_minutes, late_deduction
        if _linked_accounting():
            calc.absence_snapshot_json = json.dumps([{"date": row["date"].isoformat(), "minutes": row["absence_minutes"]} for row in time_details if row.get("absence_minutes")])
        calc.additions_pay = additions
        total_deductions += manual_deductions
        calc.gross_pay, calc.total_deductions, calc.net_pay = gross, _money(total_deductions), _money(gross - total_deductions)
        calc.calculated_at = datetime.utcnow()
    if commit:
        db.commit()
    else:
        db.flush()
    return len(profiles), None


@router.post("/payroll/periods/{period_id}/calculate")
def calculate_period(period_id: int, request: Request, db: Session = Depends(get_db)):
    _browser_admin(request, db)
    period = db.query(PayrollPeriod).filter(PayrollPeriod.id == period_id).first()
    if not period or period.status == "CLOSED":
        return RedirectResponse("/payroll?error=Periodo+no+disponible", status_code=303)
    refreshed_count, refresh_error = _calculate_period_records(db, period)
    if refresh_error:
        return RedirectResponse(
            f"/payroll?period_id={period.id}&error={quote_plus(refresh_error)}",
            status_code=303,
        )
    message = quote_plus(f"Planilla acumulada al corte actual: {refreshed_count} empleado(s) recalculado(s)")
    return RedirectResponse(f"/payroll?period_id={period.id}&ok={message}", status_code=303)


def _update_calculation_totals(db: Session, calculation: PayrollCalculation) -> None:
    planned = sum((_money(line.amount) for line in calculation.deduction_lines), Decimal("0"))
    adjustments = db.query(PayrollAdjustment).filter(
        PayrollAdjustment.period_id == calculation.period_id,
        PayrollAdjustment.employee_id == calculation.employee_id,
        PayrollAdjustment.active.is_(True),
    ).all()
    manual_deductions = sum((_money(row.amount) for row in adjustments if row.adjustment_type == "DEDUCTION"), Decimal("0"))
    additions = sum((_money(row.amount) for row in adjustments if row.adjustment_type == "ADDITION"), Decimal("0"))
    calculation.additions_pay = _money(additions)
    calculation.total_deductions = _money(planned + manual_deductions + _money(calculation.late_deduction))
    calculation.gross_pay = _money(_money(calculation.base_pay) + _money(calculation.overtime_pay) + _money(calculation.holiday_pay) + additions)
    calculation.net_pay = _money(calculation.gross_pay - calculation.total_deductions)
    calculation.calculated_at = datetime.utcnow()


@router.post("/payroll/calculations/{calculation_id}/deductions/{deduction_id}")
def update_period_deduction(calculation_id: int, deduction_id: int, request: Request, action: str = Form(...), amount: str = Form(""), reason: str = Form(..., min_length=2), db: Session = Depends(get_db)):
    user = _browser_admin(request, db)
    if _linked_accounting(): payroll_ledger.lock(db)
    calculation = db.query(PayrollCalculation).filter(PayrollCalculation.id == calculation_id).first()
    deduction = db.query(PayrollEmployeeDeduction).filter(PayrollEmployeeDeduction.id == deduction_id).first()
    if not calculation or calculation.status == "CLOSED" or not deduction or deduction.employee_id != calculation.employee_id:
        return RedirectResponse("/payroll?error=Cambio+de+deduccion+no+permitido", status_code=303)
    paid_amount, paid_installments = _debt_paid(db, deduction.id)
    remaining = max(Decimal("0"), _money(deduction.original_amount) - paid_amount)
    row = db.query(PayrollDeductionOverride).filter(PayrollDeductionOverride.period_id == calculation.period_id, PayrollDeductionOverride.employee_deduction_id == deduction.id).first()
    if not row:
        row = PayrollDeductionOverride(period_id=calculation.period_id, employee_deduction_id=deduction.id, reason=reason.strip(), created_by=user.email)
        db.add(row)
    row.reason = reason.strip()
    row.created_by = user.email
    if action == "pause":
        row.apply_charge, row.override_amount = False, None
    elif action == "restore":
        row.apply_charge, row.override_amount = True, None
    elif action == "amount":
        try:
            temporary = _money(Decimal(amount))
        except Exception:
            return RedirectResponse(f"/payroll?period_id={calculation.period_id}&error=Monto+temporal+invalido", status_code=303)
        if temporary < 0 or temporary > remaining:
            return RedirectResponse(f"/payroll?period_id={calculation.period_id}&error=Monto+temporal+invalido", status_code=303)
        row.apply_charge, row.override_amount = True, temporary
    else:
        return RedirectResponse(f"/payroll?period_id={calculation.period_id}&error=Accion+invalida", status_code=303)
    line = next((item for item in calculation.deduction_lines if item.employee_deduction_id == deduction.id), None)
    if action == "pause" and line:
        line.amount = 0
    elif action == "restore":
        restored_amount = min(_money(deduction.installment_amount), remaining)
        if line:
            line.amount = restored_amount
        else:
            calculation.deduction_lines.append(PayrollCalculationDeduction(employee_deduction_id=deduction.id, amount=restored_amount, installment_number=paid_installments + 1))
    elif action == "amount":
        if line:
            line.amount = temporary
        else:
            calculation.deduction_lines.append(PayrollCalculationDeduction(employee_deduction_id=deduction.id, amount=temporary, installment_number=paid_installments + 1))
    db.flush()
    _update_calculation_totals(db, calculation)
    db.commit()
    return RedirectResponse(f"/payroll?period_id={calculation.period_id}&ok=Deduccion+actualizada+sin+alterar+la+deuda", status_code=303)


@router.post("/payroll/periods/{period_id}/close")
def close_period(period_id: int, request: Request, db: Session = Depends(get_db)):
    user = _browser_admin(request, db)
    if _linked_accounting(): payroll_ledger.lock(db)
    period = db.query(PayrollPeriod).filter(PayrollPeriod.id == period_id).first()
    if not period or not db.query(PayrollCalculation).filter(PayrollCalculation.period_id == period_id).first():
        return RedirectResponse("/payroll?error=Calcule+la+planilla+antes+de+cerrar", status_code=303)
    if _linked_accounting():
        _check_accounting_branch(db,user,period)
        try:
            payroll_ledger.accrue(db,period,user.email)
        except (ValueError,HTTPException) as exc:
            return _ledger_error(db,period.id,exc)
    period.status = "CLOSED"
    period.closed_at = datetime.utcnow()
    db.query(PayrollCalculation).filter(PayrollCalculation.period_id == period_id).update({"status": "CLOSED"}, synchronize_session=False)
    db.commit()
    return RedirectResponse(f"/payroll?period_id={period.id}&ok=Planilla+cerrada", status_code=303)


@router.post("/payroll/adjustments")
def create_adjustment(request: Request, period_id: int = Form(...), employee_id: int = Form(...), adjustment_type: str = Form(...), description: str = Form(...), amount: Decimal = Form(0), worked_days: str = Form(""), overtime_hours: str = Form(""), db: Session = Depends(get_db)):
    user = _browser_admin(request, db)
    if _linked_accounting(): payroll_ledger.lock(db)
    period = db.query(PayrollPeriod).filter(PayrollPeriod.id == period_id).first()
    employee = db.query(HREmployee).filter(HREmployee.id == employee_id).first()
    if not period or period.status == "CLOSED" or not employee or (period.branch_id and employee.branch_id != period.branch_id):
        return RedirectResponse("/payroll?error=Ajuste+no+permitido", status_code=303)
    kind = adjustment_type.upper()
    if kind not in {"ADDITION", "DEDUCTION", "WORKED_DAYS", "OVERTIME_MINUTES"}:
        return RedirectResponse("/payroll?error=Tipo+de+ajuste+invalido", status_code=303)
    days = int(worked_days) if worked_days.isdigit() else None
    max_days = payroll_salary_days.payable_days(period) if _linked_accounting() else 16
    if kind == "WORKED_DAYS" and (days is None or days < 0 or days > max_days):
        return RedirectResponse("/payroll?error=Dias+trabajados+invalidos", status_code=303)
    if kind == "OVERTIME_MINUTES":
        try:
            overtime_minutes = int((Decimal(overtime_hours) * 60).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
        except Exception:
            return RedirectResponse(f"/payroll?period_id={period.id}&error=Horas+extra+invalidas", status_code=303)
        if overtime_minutes < 0 or overtime_minutes > 240 * 60:
            return RedirectResponse(f"/payroll?period_id={period.id}&error=Horas+extra+invalidas", status_code=303)
        days = overtime_minutes
    if kind not in {"WORKED_DAYS", "OVERTIME_MINUTES"} and _money(amount) <= 0:
        return RedirectResponse("/payroll?error=Monto+de+ajuste+invalido", status_code=303)
    adjustment = PayrollAdjustment(period_id=period.id, employee_id=employee.id, adjustment_type=kind, description=description.strip(), amount=_money(amount), worked_days=days, created_by=user.email)
    db.add(adjustment)
    db.flush()
    calculation = db.query(PayrollCalculation).filter(PayrollCalculation.period_id == period.id, PayrollCalculation.employee_id == employee.id).first()
    if calculation and kind == "WORKED_DAYS":
        calculation.days_worked = days
        calculation.base_pay = _money((_money(calculation.monthly_salary) / Decimal("30")) * Decimal(days))
        _update_calculation_totals(db, calculation)
    elif calculation and kind == "OVERTIME_MINUTES":
        calculation.overtime_minutes = days
        calculation.overtime_pay = _money((Decimal(days) / Decimal("60")) * (_money(calculation.monthly_salary) / Decimal("240")) * 2)
        _update_calculation_totals(db, calculation)
    elif calculation and kind in {"ADDITION", "DEDUCTION"}:
        _update_calculation_totals(db, calculation)
    db.commit()
    return RedirectResponse(f"/payroll?period_id={period.id}&ok=Ajuste+registrado+y+neto+actualizado", status_code=303)


@router.post("/payroll/adjustments/{adjustment_id}/void")
def void_adjustment(adjustment_id: int, request: Request, reason: str = Form(...), db: Session = Depends(get_db)):
    user = _browser_admin(request, db)
    if _linked_accounting(): payroll_ledger.lock(db)
    row = db.query(PayrollAdjustment).filter(PayrollAdjustment.id == adjustment_id, PayrollAdjustment.active.is_(True)).first()
    if not row or row.period.status == "CLOSED":
        return RedirectResponse("/payroll/reports?error=Ajuste+no+anulable", status_code=303)
    row.active, row.void_reason, row.voided_by, row.voided_at = False, reason.strip(), user.email, datetime.utcnow()
    db.commit()
    return RedirectResponse(f"/payroll/reports?period_id={row.period_id}&ok=Ajuste+anulado", status_code=303)


@router.post("/payroll/payments")
def create_payment(request: Request, period_id: int = Form(...), payment_date: date = Form(...), payment_method: str = Form("EFECTIVO"), reference: str = Form(""), journal_id: str = Form(""), cash_bodega_id: str = Form(""), db: Session = Depends(get_db)):
    user = _browser_admin(request, db)
    if _linked_accounting(): payroll_ledger.lock(db)
    period = db.query(PayrollPeriod).filter(PayrollPeriod.id == period_id, PayrollPeriod.status == "CLOSED").first()
    if not period or not period.branch_id:
        return RedirectResponse("/payroll?error=Solo+puede+pagar+una+planilla+cerrada+con+sucursal", status_code=303)
    already_paid = db.query(PayrollPayment).filter(PayrollPayment.period_id == period.id, PayrollPayment.status == "PAID").first()
    if already_paid:
        return RedirectResponse("/payroll?error=La+planilla+ya+tiene+un+pago+activo", status_code=303)
    total = _money(db.query(func.sum(PayrollCalculation.net_pay)).filter(PayrollCalculation.period_id == period.id).scalar())
    if payment_method not in {'EFECTIVO','TRANSFERENCIA','CHEQUE'}:
        return RedirectResponse('/payroll?error=Metodo+de+pago+invalido',status_code=303)
    payment=PayrollPayment(period_id=period.id, branch_id=period.branch_id, amount=total, payment_date=payment_date, payment_method=payment_method, reference=reference.strip() or None, created_by=user.email)
    db.add(payment)
    if _linked_accounting():
        _check_accounting_branch(db,user,period)
        try:
            db.flush()
            from . import web
            warehouse = db.get(Bodega,int(cash_bodega_id)) if cash_bodega_id else web._resolve_branch_bodega(db,user)[1]
            payroll_ledger.pay(db,payment,user.email,journal_id,warehouse)
        except (ValueError,HTTPException) as exc:
            return _ledger_error(db,period.id,exc)
    db.commit()
    return RedirectResponse(f"/payroll?period_id={period.id}&ok=Pago+de+planilla+registrado", status_code=303)


@router.post("/payroll/payments/{payment_id}/void")
def void_payment(payment_id: int, request: Request, reason: str = Form(...), db: Session = Depends(get_db)):
    user = _browser_admin(request, db)
    if _linked_accounting(): payroll_ledger.lock(db)
    payment = db.query(PayrollPayment).filter(PayrollPayment.id == payment_id, PayrollPayment.status == "PAID").first()
    if not payment:
        return RedirectResponse("/payroll?error=Pago+no+encontrado", status_code=303)
    if _linked_accounting():
        _check_accounting_branch(db,user,payment.period)
        try:
            if len(reason.strip())<5:raise ValueError('Detalla el motivo de la anulación')
            from . import web
            payroll_ledger.void(db,payment,user.email,reason.strip(),web.local_today())
        except (ValueError,HTTPException) as exc:
            return _ledger_error(db,payment.period_id,exc)
    payment.status, payment.void_reason, payment.voided_by, payment.voided_at = "VOID", reason.strip(), user.email, datetime.utcnow()
    db.commit()
    return RedirectResponse(f"/payroll?period_id={payment.period_id}&ok=Pago+anulado+con+trazabilidad", status_code=303)


@router.get("/payroll/reports")
def payroll_reports(request: Request, period_id: str = "", branch_id: str = "", db: Session = Depends(get_db)):
    user = _browser_admin(request, db)
    branches = db.query(Branch).filter(Branch.activo.is_(True)).order_by(Branch.name).all()
    periods_query = db.query(PayrollPeriod).order_by(PayrollPeriod.date_from.desc())
    if branch_id.isdigit():
        periods_query = periods_query.filter(PayrollPeriod.branch_id == int(branch_id))
    periods = periods_query.all()
    selected = db.query(PayrollPeriod).filter(PayrollPeriod.id == int(period_id)).first() if period_id.isdigit() else (periods[0] if periods else None)
    calculations = (
        db.query(PayrollCalculation)
        .join(HREmployee, HREmployee.id == PayrollCalculation.employee_id)
        .outerjoin(HRArea, HRArea.id == HREmployee.area_id)
        .filter(PayrollCalculation.period_id == selected.id)
        .order_by(HRArea.name, HREmployee.full_name)
        .all()
        if selected else []
    )
    area_groups = {}
    for calc in calculations:
        area_name = calc.employee.area.name if calc.employee.area else "Sin area"
        area_groups.setdefault(area_name, []).append(calc)
    deduction_lines = (
        db.query(PayrollCalculationDeduction)
        .join(PayrollCalculation)
        .filter(PayrollCalculation.period_id == selected.id, PayrollCalculationDeduction.amount > 0).all()
        if selected else []
    )
    adjustments = (
        db.query(PayrollAdjustment)
        .join(HREmployee, HREmployee.id == PayrollAdjustment.employee_id)
        .filter(PayrollAdjustment.period_id == selected.id)
        .order_by(PayrollAdjustment.created_at.desc()).all()
        if selected else []
    )
    debts = db.query(PayrollEmployeeDeduction).join(HREmployee)
    if branch_id.isdigit():
        debts = debts.filter(HREmployee.branch_id == int(branch_id))
    debt_rows = []
    for debt in debts.order_by(HREmployee.full_name).all():
        paid_lines = db.query(PayrollCalculationDeduction).join(PayrollCalculation).join(PayrollPeriod).filter(PayrollCalculationDeduction.employee_deduction_id == debt.id, PayrollCalculationDeduction.amount > 0, PayrollPeriod.status == "CLOSED").order_by(PayrollPeriod.date_from).all()
        debt_rows.append({"debt": debt, "lines": paid_lines, **_debt_schedule(db, debt)})
    report_summary = {
        "employees": len(calculations),
        "gross": _money(sum((_money(row.gross_pay) for row in calculations), Decimal("0"))),
        "deductions": _money(sum((_money(row.total_deductions) for row in calculations), Decimal("0"))),
        "net": _money(sum((_money(row.net_pay) for row in calculations), Decimal("0"))),
        "overtime_minutes": sum((row.overtime_minutes or 0 for row in calculations), 0),
    }
    return request.app.state.templates.TemplateResponse("payroll_reports.html", {"request": request, "user": user, "branches": branches, "periods": periods, "selected_period": selected, "area_groups": area_groups, "calculations": calculations, "deduction_lines": deduction_lines, "adjustments": adjustments, "debt_rows": debt_rows, "report_summary": report_summary})


@router.get("/payroll/periods/{period_id}/report.html")
def payroll_period_html(period_id: int, request: Request, db: Session = Depends(get_db)):
    _browser_admin(request, db)
    period = db.query(PayrollPeriod).filter(PayrollPeriod.id == period_id).first()
    if not period:
        raise HTTPException(404, "Periodo de planilla no encontrado")
    calculations = (
        db.query(PayrollCalculation)
        .join(HREmployee, HREmployee.id == PayrollCalculation.employee_id)
        .outerjoin(HRArea, HRArea.id == HREmployee.area_id)
        .filter(PayrollCalculation.period_id == period.id)
        .order_by(HRArea.name, HREmployee.full_name)
        .all()
    )
    if not calculations:
        return RedirectResponse(f"/payroll/reports?period_id={period.id}&error=Calcule+la+planilla+antes+de+abrir+el+reporte", status_code=303)
    area_groups = {}
    for calculation in calculations:
        area_name = calculation.employee.area.name if calculation.employee.area else "Sin área"
        area_groups.setdefault(area_name, []).append(calculation)
    summary = {
        "employees": len(calculations),
        "base": _money(sum((_money(row.base_pay) for row in calculations), Decimal("0"))),
        "additions": _money(sum((_money(row.additions_pay) + _money(row.overtime_pay) + _money(row.holiday_pay) for row in calculations), Decimal("0"))),
        "deductions": _money(sum((_money(row.total_deductions) for row in calculations), Decimal("0"))),
        "net": _money(sum((_money(row.net_pay) for row in calculations), Decimal("0"))),
    }
    return request.app.state.templates.TemplateResponse(
        "payroll_period_report.html",
        {
            "request": request,
            "period": period,
            "area_groups": area_groups,
            "summary": summary,
            "generated_at": datetime.now(),
            "branding": getattr(request.state, "branding", {}) or {},
            "format_money": _format_money,
        },
    )


@router.get("/payroll/periods/{period_id}/employees/{employee_id}/kardex.pdf")
def payroll_employee_kardex_pdf(period_id: int, employee_id: int, request: Request, db: Session = Depends(get_db)):
    _browser_admin(request, db)
    period = db.query(PayrollPeriod).filter(PayrollPeriod.id == period_id).first()
    calculation = db.query(PayrollCalculation).filter(
        PayrollCalculation.period_id == period_id,
        PayrollCalculation.employee_id == employee_id,
    ).first()
    if not period or not calculation:
        raise HTTPException(404, "Kardex de planilla no encontrado")
    movements, totals = _build_employee_kardex(db, period, calculation)
    if totals is None:
        raise HTTPException(400, "No se puede generar el kardex sin política de marcadas")

    from reportlab.lib import colors
    from reportlab.lib.enums import TA_CENTER, TA_LEFT, TA_RIGHT
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.platypus import KeepTogether, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle
    from xml.sax.saxutils import escape

    buffer = BytesIO()
    page_size = landscape(A4)
    doc = SimpleDocTemplate(
        buffer,
        pagesize=page_size,
        leftMargin=10 * mm,
        rightMargin=10 * mm,
        topMargin=14 * mm,
        bottomMargin=14 * mm,
        title=f"Kardex {calculation.employee.full_name} - {period.code}",
        author="Hollywood Pacas",
    )
    styles = getSampleStyleSheet()
    title_style = ParagraphStyle("KardexTitle", parent=styles["Title"], fontName="Helvetica-Bold", fontSize=16, leading=19, textColor=colors.HexColor("#123B72"), alignment=TA_LEFT, spaceAfter=2)
    subtitle_style = ParagraphStyle("KardexSubtitle", parent=styles["Normal"], fontSize=8.5, leading=11, textColor=colors.HexColor("#5B6472"))
    cell_style = ParagraphStyle("KardexCell", parent=styles["Normal"], fontSize=7, leading=9, textColor=colors.HexColor("#172033"))
    detail_style = ParagraphStyle("KardexDetail", parent=cell_style, fontSize=6.5, leading=8, textColor=colors.HexColor("#626B79"))
    money_style = ParagraphStyle("KardexMoney", parent=cell_style, alignment=TA_RIGHT, fontName="Helvetica-Bold")
    header_style = ParagraphStyle("KardexHeader", parent=cell_style, alignment=TA_CENTER, fontName="Helvetica-Bold", textColor=colors.white, fontSize=6.5)

    employee = calculation.employee
    branch_name = employee.branch.name if employee.branch else (period.branch.name if period.branch else "Sin sucursal")
    area_name = employee.area.name if employee.area else "Sin área"
    story = [
        Paragraph("HOLLYWOOD PACAS", title_style),
        Paragraph("Kardex individual de planilla y control de marcadas", subtitle_style),
        Spacer(1, 4 * mm),
    ]
    identity = Table([
        [Paragraph("<b>Empleado</b><br/>" + escape(employee.full_name), cell_style), Paragraph("<b>Código</b><br/>" + escape(employee.employee_code), cell_style), Paragraph("<b>Sucursal / área</b><br/>" + escape(f"{branch_name} · {area_name}"), cell_style), Paragraph("<b>Período</b><br/>" + escape(f"{period.date_from:%d/%m/%Y} al {period.date_to:%d/%m/%Y}"), cell_style)],
    ], colWidths=[82 * mm, 38 * mm, 70 * mm, 67 * mm])
    identity.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#F3F6FA")), ("BOX", (0, 0), (-1, -1), .5, colors.HexColor("#CFD7E3")), ("INNERGRID", (0, 0), (-1, -1), .35, colors.HexColor("#DCE2EA")), ("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("LEFTPADDING", (0, 0), (-1, -1), 7), ("RIGHTPADDING", (0, 0), (-1, -1), 7), ("TOPPADDING", (0, 0), (-1, -1), 6), ("BOTTOMPADDING", (0, 0), (-1, -1), 6)]))
    story.extend([identity, Spacer(1, 3 * mm)])

    summary = Table([
        [Paragraph("TOTAL INGRESOS", header_style), Paragraph("TOTAL DEDUCCIONES", header_style), Paragraph("NETO DEL KARDEX", header_style), Paragraph("NETO EN PLANILLA", header_style)],
        [Paragraph(f"C$ {_format_money(totals['credits'])}", money_style), Paragraph(f"C$ {_format_money(totals['debits'])}", money_style), Paragraph(f"C$ {_format_money(totals['balance'])}", money_style), Paragraph(f"C$ {_format_money(totals['expected'])}", money_style)],
    ], colWidths=[64.25 * mm] * 4)
    summary.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#123B72")), ("BACKGROUND", (0, 1), (-1, 1), colors.HexColor("#F8FAFC")), ("BOX", (0, 0), (-1, -1), .5, colors.HexColor("#CBD5E1")), ("INNERGRID", (0, 0), (-1, -1), .35, colors.HexColor("#DCE2EA")), ("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("TOPPADDING", (0, 0), (-1, -1), 5), ("BOTTOMPADDING", (0, 0), (-1, -1), 5)]))
    audit_summary = Table([
        [Paragraph("DOMINGOS CON EXTRA", header_style), Paragraph("HORAS EXTRA", header_style), Paragraph("FERIADOS PAGADOS", header_style), Paragraph("MARCADAS MANUALES", header_style)],
        [Paragraph(str(totals["sundays_worked"]), cell_style), Paragraph(f"{Decimal(totals['overtime_minutes']) / Decimal('60'):.2f} h · C$ {_format_money(totals['overtime_value'])}", cell_style), Paragraph(f"{totals['holiday_days']} día(s) · C$ {_format_money(totals['holiday_value'])}", cell_style), Paragraph(str(totals["manual_punches"]), cell_style)],
    ], colWidths=[64.25 * mm] * 4)
    audit_summary.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#52677F")), ("BACKGROUND", (0, 1), (-1, 1), colors.white), ("BOX", (0, 0), (-1, -1), .5, colors.HexColor("#CBD5E1")), ("INNERGRID", (0, 0), (-1, -1), .35, colors.HexColor("#DCE2EA")), ("ALIGN", (0, 1), (-1, 1), "CENTER"), ("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("TOPPADDING", (0, 0), (-1, -1), 5), ("BOTTOMPADDING", (0, 0), (-1, -1), 5)]))
    story.extend([KeepTogether(summary), Spacer(1, 2 * mm), KeepTogether(audit_summary), Spacer(1, 4 * mm)])

    table_data = [[Paragraph(label, header_style) for label in ("Fecha", "Tipo", "Movimiento / detalle", "Entrada", "Salida", "Ingreso", "Deducción", "Saldo")]]
    for movement in movements:
        entry_label = movement["entry"].strftime("%I:%M:%S %p") if movement["entry"] else "—"
        exit_label = movement["exit"].strftime("%I:%M:%S %p") if movement["exit"] else "—"
        concept = f"<b>{escape(str(movement['concept']))}</b><br/><font color='#626B79'>{escape(str(movement['detail']))}</font>"
        table_data.append([
            Paragraph(movement["date"].strftime("%d/%m/%Y"), cell_style),
            Paragraph(escape(str(movement["type"])), cell_style),
            Paragraph(concept, detail_style),
            Paragraph(entry_label, cell_style),
            Paragraph(exit_label, cell_style),
            Paragraph(f"+ C$ {_format_money(movement['credit'])}" if movement["credit"] else "—", money_style),
            Paragraph(f"- C$ {_format_money(movement['debit'])}" if movement["debit"] else "—", money_style),
            Paragraph(f"C$ {_format_money(movement['balance'])}", money_style),
        ])
    table_data.append([Paragraph("TOTALES", header_style), "", "", "", "", Paragraph(f"C$ {_format_money(totals['credits'])}", money_style), Paragraph(f"C$ {_format_money(totals['debits'])}", money_style), Paragraph(f"C$ {_format_money(totals['balance'])}", money_style)])
    movement_table = Table(table_data, repeatRows=1, colWidths=[18 * mm, 22 * mm, 82 * mm, 24 * mm, 24 * mm, 29 * mm, 29 * mm, 29 * mm])
    movement_table.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#123B72")), ("GRID", (0, 0), (-1, -2), .3, colors.HexColor("#D8DEE8")), ("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("LEFTPADDING", (0, 0), (-1, -1), 4), ("RIGHTPADDING", (0, 0), (-1, -1), 4), ("TOPPADDING", (0, 0), (-1, -1), 4), ("BOTTOMPADDING", (0, 0), (-1, -1), 4), ("ROWBACKGROUNDS", (0, 1), (-1, -2), [colors.white, colors.HexColor("#F8FAFC")]), ("BACKGROUND", (0, -1), (-1, -1), colors.HexColor("#E8EEF7")), ("SPAN", (0, -1), (4, -1)), ("ALIGN", (0, -1), (0, -1), "RIGHT"), ("LINEABOVE", (0, -1), (-1, -1), 1, colors.HexColor("#123B72"))]))
    story.append(movement_table)

    def page_footer(canvas, document):
        canvas.saveState()
        canvas.setStrokeColor(colors.HexColor("#D8DEE8"))
        canvas.line(10 * mm, 10 * mm, page_size[0] - 10 * mm, 10 * mm)
        canvas.setFont("Helvetica", 7)
        canvas.setFillColor(colors.HexColor("#6B7280"))
        canvas.drawString(10 * mm, 6.5 * mm, f"Generado: {datetime.now():%d/%m/%Y %I:%M %p}")
        canvas.drawRightString(page_size[0] - 10 * mm, 6.5 * mm, f"Página {document.page}")
        canvas.restoreState()

    doc.build(story, onFirstPage=page_footer, onLaterPages=page_footer)
    buffer.seek(0)
    safe_code = "".join(character if character.isalnum() or character in "-_" else "_" for character in employee.employee_code)
    return StreamingResponse(buffer, media_type="application/pdf", headers={"Content-Disposition": f'inline; filename="kardex_{safe_code}_{period.code}.pdf"'})


@router.get("/payroll/periods/{period_id}/report.pdf")
def payroll_period_pdf(period_id: int, request: Request, db: Session = Depends(get_db)):
    _browser_admin(request, db)
    period = db.query(PayrollPeriod).filter(PayrollPeriod.id == period_id).first()
    if not period:
        raise HTTPException(404, "Periodo de planilla no encontrado")
    calculations = (
        db.query(PayrollCalculation)
        .join(HREmployee, HREmployee.id == PayrollCalculation.employee_id)
        .filter(PayrollCalculation.period_id == period.id)
        .order_by(HREmployee.area_id, HREmployee.full_name)
        .all()
    )
    if not calculations:
        return RedirectResponse(f"/payroll/reports?period_id={period.id}&error=Calcule+la+planilla+antes+de+imprimir", status_code=303)

    from reportlab.lib import colors
    from reportlab.lib.enums import TA_CENTER, TA_LEFT, TA_RIGHT
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.platypus import PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    buffer = BytesIO()
    page_size = landscape(A4)
    doc = SimpleDocTemplate(buffer, pagesize=page_size, leftMargin=10 * mm, rightMargin=10 * mm, topMargin=10 * mm, bottomMargin=12 * mm, title=f"Planilla {period.code}", author="Hollywood Pacas")
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(name="PayrollTitle", parent=styles["Title"], fontSize=16, leading=19, alignment=TA_CENTER, textColor=colors.HexColor("#172554")))
    styles.add(ParagraphStyle(name="PayrollSmall", parent=styles["Normal"], fontSize=7, leading=9))
    styles.add(ParagraphStyle(name="PayrollRight", parent=styles["Normal"], fontSize=7, leading=9, alignment=TA_RIGHT))
    styles.add(ParagraphStyle(name="PayrollMeta", parent=styles["Normal"], fontSize=8, leading=11, textColor=colors.HexColor("#475569")))
    branch_name = period.branch.name if period.branch else "Sucursal sin asignar"
    company_title = f"HOLLYWOOD PACAS - {branch_name.upper()}"
    target_days = (period.date_to - period.date_from).days + 1
    if _linked_accounting() and period.status != "CLOSED":
        target_days = payroll_salary_days.payable_days(period)
    calculated_at = max((row.calculated_at for row in calculations if row.calculated_at), default=datetime.now())
    status_label = "CERRADA" if period.status == "CLOSED" else "BORRADOR / ACUMULADO"
    header = Table(
        [[Paragraph(company_title, styles["PayrollTitle"]), Paragraph(f"<b>{status_label}</b><br/><font size='8'>Planilla {period.code}</font>", styles["PayrollRight"])]],
        colWidths=[215 * mm, 62 * mm],
    )
    header.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#eff6ff")), ("BOX", (0, 0), (-1, -1), .8, colors.HexColor("#1d4ed8")), ("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("LEFTPADDING", (0, 0), (-1, -1), 8), ("RIGHTPADDING", (0, 0), (-1, -1), 8), ("TOPPADDING", (0, 0), (-1, -1), 7), ("BOTTOMPADDING", (0, 0), (-1, -1), 7)]))
    period_meta = Table(
        [["PERIODO", "FECHA DE PAGO", "CORTE DEL CALCULO", "COLABORADORES"], [f"{period.date_from:%d/%m/%Y} al {period.date_to:%d/%m/%Y}", f"{period.pay_date:%d/%m/%Y}", f"{calculated_at:%d/%m/%Y %I:%M %p}", str(len(calculations))]],
        colWidths=[78 * mm, 61 * mm, 78 * mm, 60 * mm],
    )
    period_meta.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#172554")), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white), ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"), ("FONTNAME", (0, 1), (-1, 1), "Helvetica-Bold"), ("FONTSIZE", (0, 0), (-1, -1), 8), ("ALIGN", (0, 0), (-1, -1), "CENTER"), ("BOX", (0, 0), (-1, -1), .5, colors.HexColor("#94a3b8")), ("INNERGRID", (0, 0), (-1, -1), .25, colors.HexColor("#cbd5e1")), ("TOPPADDING", (0, 0), (-1, -1), 5), ("BOTTOMPADDING", (0, 0), (-1, -1), 5)]))
    story = [header, Spacer(1, 3 * mm), period_meta, Spacer(1, 5 * mm)]

    groups = {}
    for calc in calculations:
        groups.setdefault(calc.employee.area.name if calc.employee.area else "Sin area", []).append(calc)
    grand = {"base": Decimal("0"), "add": Decimal("0"), "extra": Decimal("0"), "holiday": Decimal("0"), "ded": Decimal("0"), "net": Decimal("0")}
    widths = [50*mm, 14*mm, 31*mm, 28*mm, 22*mm, 30*mm, 28*mm, 32*mm, 42*mm]
    for area, rows in groups.items():
        area_header = Table([[f"AREA: {area.upper()}", f"{len(rows)} empleado(s)"]], colWidths=[220 * mm, 57 * mm])
        area_header.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#dbeafe")), ("TEXTCOLOR", (0, 0), (-1, -1), colors.HexColor("#172554")), ("FONTNAME", (0, 0), (-1, -1), "Helvetica-Bold"), ("ALIGN", (1, 0), (1, 0), "RIGHT"), ("BOTTOMPADDING", (0, 0), (-1, -1), 5), ("TOPPADDING", (0, 0), (-1, -1), 5)]))
        story.append(area_header)
        data = [["Empleado / codigo", "Dias", "Base acumulada", "Adiciones", "H. extra", "Pago extra", "Feriados", "Deducciones", "Neto a recibir"]]
        area_total = {key: Decimal("0") for key in grand}
        for row in rows:
            overtime_hours = Decimal(row.overtime_minutes or 0) / Decimal("60")
            employee_label = f"<b>{row.employee.full_name}</b><br/><font color='#64748b'>{row.employee.employee_code}</font>"
            data.append([Paragraph(employee_label, styles["PayrollSmall"]), f"{row.days_worked}/{target_days}", f"C$ {_money(row.base_pay):,.2f}", f"C$ {_money(row.additions_pay):,.2f}", f"{overtime_hours:.2f} h", f"C$ {_money(row.overtime_pay):,.2f}", f"C$ {_money(row.holiday_pay):,.2f}", f"C$ {_money(row.total_deductions):,.2f}", f"C$ {_money(row.net_pay):,.2f}"])
            for key, value in (("base", row.base_pay), ("add", row.additions_pay), ("extra", row.overtime_pay), ("holiday", row.holiday_pay), ("ded", row.total_deductions), ("net", row.net_pay)):
                area_total[key] += _money(value)
                grand[key] += _money(value)
        data.append(["TOTAL AREA", "", f"C$ {area_total['base']:,.2f}", f"C$ {area_total['add']:,.2f}", "", f"C$ {area_total['extra']:,.2f}", f"C$ {area_total['holiday']:,.2f}", f"C$ {area_total['ded']:,.2f}", f"C$ {area_total['net']:,.2f}"])
        table = Table(data, colWidths=widths, repeatRows=1)
        table.setStyle(TableStyle([("BACKGROUND", (0,0), (-1,0), colors.HexColor("#172554")), ("TEXTCOLOR", (0,0), (-1,0), colors.white), ("FONTNAME", (0,0), (-1,0), "Helvetica-Bold"), ("BACKGROUND", (0,-1), (-1,-1), colors.HexColor("#e2e8f0")), ("FONTNAME", (0,-1), (-1,-1), "Helvetica-Bold"), ("GRID", (0,0), (-1,-1), .35, colors.HexColor("#94a3b8")), ("FONTSIZE", (0,0), (-1,-1), 6.7), ("ALIGN", (1,1), (-1,-1), "RIGHT"), ("VALIGN", (0,0), (-1,-1), "MIDDLE"), ("ROWBACKGROUNDS", (0,1), (-1,-2), [colors.white, colors.HexColor("#f8fafc")]), ("TOPPADDING", (0,0), (-1,-1), 4), ("BOTTOMPADDING", (0,0), (-1,-1), 4)]))
        story.extend([table, Spacer(1, 4 * mm)])

    total_extra_hours = Decimal(sum((row.overtime_minutes or 0 for row in calculations), 0)) / Decimal("60")
    summary = Table([["RESUMEN GENERAL", "Base acumulada", "Adiciones", "Horas extra", "Feriados", "Deducciones", "NETO TOTAL"], [branch_name, f"C$ {grand['base']:,.2f}", f"C$ {grand['add']:,.2f}", f"{total_extra_hours:.2f} h / C$ {grand['extra']:,.2f}", f"C$ {grand['holiday']:,.2f}", f"C$ {grand['ded']:,.2f}", f"C$ {grand['net']:,.2f}"]], colWidths=[53*mm, 35*mm, 32*mm, 47*mm, 31*mm, 35*mm, 44*mm])
    summary.setStyle(TableStyle([("BACKGROUND", (0,0), (-1,0), colors.HexColor("#10233f")), ("TEXTCOLOR", (0,0), (-1,0), colors.white), ("BACKGROUND", (0,1), (-1,1), colors.HexColor("#eef4ff")), ("FONTNAME", (0,0), (-1,-1), "Helvetica-Bold"), ("GRID", (0,0), (-1,-1), .5, colors.HexColor("#94a3b8")), ("FONTSIZE", (0,0), (-1,-1), 8), ("ALIGN", (1,1), (-1,-1), "RIGHT"), ("TOPPADDING", (0,0), (-1,-1), 6), ("BOTTOMPADDING", (0,0), (-1,-1), 6)]))
    story.extend([summary, Spacer(1, 13 * mm), Table([["______________________________", "______________________________", "______________________________"], ["Elaborado por", "Revisado por", "Autorizado por"]], colWidths=[92.33*mm, 92.33*mm, 92.34*mm], style=TableStyle([("ALIGN", (0,0), (-1,-1), "CENTER"), ("FONTSIZE", (0,0), (-1,-1), 8)]))])

    def footer(canvas, document):
        canvas.saveState()
        canvas.setStrokeColor(colors.HexColor("#d9e1ea"))
        canvas.roundRect(6 * mm, 6 * mm, page_size[0] - 12 * mm, page_size[1] - 12 * mm, 2 * mm, stroke=1, fill=0)
        canvas.setStrokeColor(colors.HexColor("#cbd5e1"))
        canvas.line(10 * mm, 10 * mm, page_size[0] - 10 * mm, 10 * mm)
        canvas.setFont("Helvetica", 7)
        canvas.setFillColor(colors.HexColor("#475569"))
        canvas.drawString(10 * mm, 6 * mm, "Hollywood Pacas · Documento de control interno de planilla")
        canvas.drawRightString(page_size[0] - 10 * mm, 7 * mm, f"Pagina {document.page}")
        canvas.restoreState()

    doc.build(story, onFirstPage=footer, onLaterPages=footer)
    buffer.seek(0)
    filename = f"planilla_{period.branch.code if period.branch else 'sucursal'}_{period.date_from:%Y%m%d}_{period.date_to:%Y%m%d}.pdf"
    return StreamingResponse(buffer, media_type="application/pdf", headers={"Content-Disposition": f'inline; filename="{filename}"'})


@router.get("/payroll/settlements")
def payroll_settlements(request: Request, branch_id: str = "", as_of: str = "", db: Session = Depends(get_db)):
    user = _browser_admin(request, db)
    try:
        from . import web
        cutoff = date.fromisoformat(as_of) if as_of else web.local_today()
    except ValueError:
        cutoff = web.local_today()
    scope = web._user_scoped_branch_ids(db, user)
    branches = db.query(Branch).filter(Branch.activo.is_(True)).order_by(Branch.id).all()
    if scope:
        branches = [b for b in branches if b.id in scope]
    selected_branch = next((b for b in branches if str(b.id) == branch_id), None)
    if branch_id and not selected_branch:
        raise HTTPException(403, "Sucursal no autorizada")
    selected_branch = selected_branch or next((b for b in branches if b.id == user.default_branch_id), None) or (branches[0] if branches else None)
    query = db.query(PayrollEmployeeProfile).join(HREmployee).filter(PayrollEmployeeProfile.active.is_(True), HREmployee.status.in_(["ACTIVE","INACTIVE"]), HREmployee.branch_id == (selected_branch.id if selected_branch else -1))
    accruals = []
    for profile in query.order_by(HREmployee.full_name).all():
        values = _benefit_preview(profile,profile.employee,cutoff)
        if _linked_accounting():
            from ..core.payroll_benefits import balance
            try:
                available=balance(db,profile,cutoff)
                values['vacation_days'],values['vacation_amount']=available['days'],available['amount']
            except ValueError:
                values['vacation_days']=values['vacation_amount']=Decimal(0)
        accruals.append({'profile':profile,'employee':profile.employee,**values})
    settlements = db.query(PayrollSettlement).filter(PayrollSettlement.branch_id == (selected_branch.id if selected_branch else -1)).order_by(PayrollSettlement.created_at.desc()).limit(100).all()
    from ..core import payroll_settlement_debts as settlement_debts
    reviews = {row.id: settlement_debts.read(row) for row in settlements}
    from ..core.payroll_settlement_vacation_summary import build as vacation_summary
    vacation_reviews = {row.id: vacation_summary(db,row) for row in settlements}
    return request.app.state.templates.TemplateResponse("payroll_settlements.html", {"request": request, "user": user, "branches": branches, "selected_branch": selected_branch, "accruals": accruals, "settlements": settlements, "debt_reviews": reviews, "vacation_reviews": vacation_reviews, "as_of": cutoff, "journals": db.query(AccountingJournal).filter(AccountingJournal.active.is_(True),AccountingJournal.kind.in_(["CASH","BANK"])).all(), "warehouses": db.query(Bodega).all(), "linked_accounting": _linked_accounting()})


@router.post("/payroll/settlements")
def create_settlement(request: Request, employee_id: int = Form(...), termination_date: date = Form(...), reason_code: str = Form(...), reason_detail: str = Form(...), apply_seniority: Optional[str] = Form(None), other_additions: Decimal = Form(0), manual_deductions: Decimal = Form(0), db: Session = Depends(get_db), other_additions_detail: str = Form("")):
    user = _browser_admin(request, db)
    profile = db.query(PayrollEmployeeProfile).filter(PayrollEmployeeProfile.employee_id == employee_id, PayrollEmployeeProfile.active.is_(True)).first()
    if not profile or not profile.employee.branch_id:
        return RedirectResponse("/payroll/settlements?error=Empleado+sin+perfil+o+sucursal", status_code=303)
    payroll_ledger.lock(db)
    db.refresh(profile)
    if contract_renewals.blocking_settlements(db, profile).first():
        return RedirectResponse("/payroll/settlements?error=El+empleado+ya+tiene+una+liquidacion+activa", status_code=303)
    _check_accounting_branch(db,user,profile.employee)
    from ..core import payroll_settlement_validation as validation
    try:
        validation.profile(profile,termination_date)
        if reason_code not in validation.REASONS or not 1<=len(reason_detail.strip())<=300:
            raise ValueError('Selecciona un motivo válido y detállalo en un máximo de 300 caracteres')
        additions,addition_detail=validation.additions(other_additions,other_additions_detail if isinstance(other_additions_detail,str) else '')
        validation.money_input(manual_deductions,'Deducción manual')
    except ValueError as exc:
        db.rollback()
        return RedirectResponse(f'/payroll/settlements?branch_id={profile.employee.branch_id}&error='+quote_plus(str(exc)),303)
    preview = _benefit_preview(profile, profile.employee, termination_date)
    if _linked_accounting():
        from ..core.payroll_benefits import balance
        try:
            vacation = balance(db,profile,termination_date)
            preview["vacation_days"], preview["vacation_amount"] = vacation["days"], vacation["amount"]
        except ValueError as exc:
            db.rollback()
            return RedirectResponse("/payroll/settlements?error="+quote_plus(str(exc)),status_code=303)
    if not preview["start"] or termination_date < preview["start"]:
        return RedirectResponse("/payroll/settlements?error=Revise+la+fecha+de+ingreso", status_code=303)
    use_seniority = apply_seniority == "on"
    settlement_seniority_days = max(Decimal("0"), preview["seniority_days"]) if use_seniority and preview["service_days"] > 0 else Decimal("0")
    seniority_amount = _money(_money(profile.monthly_salary) / 30 * settlement_seniority_days)
    gross = _money(preview["vacation_amount"] + preview["bonus_amount"] + seniority_amount + additions)
    deductions = Decimal(0)
    if not additions.is_finite() or not _money(manual_deductions).is_finite() or additions<0 or _money(manual_deductions)<0:
        db.rollback()
        return RedirectResponse('/payroll/settlements?error=Revise+los+importes%3A+deben+ser+finitos+y+no+negativos',status_code=303)
    row = PayrollSettlement(employee_id=employee_id, branch_id=profile.employee.branch_id, termination_date=termination_date, reason_code=reason_code, reason_detail=reason_detail.strip(), salary_snapshot=_money(profile.monthly_salary), service_days=preview["service_days"], vacation_days=preview["vacation_days"], vacation_amount=preview["vacation_amount"], bonus_days=preview["bonus_days"], bonus_amount=preview["bonus_amount"], seniority_days=settlement_seniority_days, seniority_amount=seniority_amount, other_additions=additions, other_additions_detail=addition_detail, deductions_amount=deductions, gross_amount=gross, net_amount=_money(gross - deductions), apply_seniority=use_seniority, created_by=user.email)
    db.add(row)
    db.flush()
    from ..core import payroll_settlement_debts as settlement_debts
    settlement_debts.apply(db,row,manual_deductions)
    db.commit()
    return RedirectResponse(f"/payroll/settlements?branch_id={row.branch_id}&ok=Liquidacion+calculada+en+borrador", status_code=303)


@router.post("/payroll/settlements/{settlement_id}/refresh-debts")
def refresh_settlement_debts(settlement_id: int, request: Request, db: Session = Depends(get_db), other_additions: Optional[Decimal] = Form(None), other_additions_detail: Optional[str] = Form(None)):
    user = _browser_admin(request,db)
    payroll_ledger.lock(db)
    row = db.query(PayrollSettlement).filter_by(id=settlement_id,status='DRAFT').with_for_update().first()
    if not row:raise HTTPException(404,'Borrador no disponible')
    _check_accounting_branch(db,user,row)
    from ..core import payroll_settlement_debts as service
    profile=db.query(PayrollEmployeeProfile).filter_by(employee_id=row.employee_id,active=True).first()
    if not profile:raise HTTPException(400,'Perfil laboral no disponible')
    from ..core import payroll_settlement_validation as validation
    try:
        validation.profile(profile,row.termination_date)
        if isinstance(other_additions,Decimal):
            row.other_additions,row.other_additions_detail=validation.additions(other_additions,other_additions_detail if isinstance(other_additions_detail,str) else row.other_additions_detail)
    except ValueError as exc:
        db.rollback()
        return RedirectResponse(f'/payroll/settlements?branch_id={row.branch_id}&error='+quote_plus(str(exc)),303)
    values=_benefit_preview(profile,profile.employee,row.termination_date)
    if not values['start'] or row.termination_date<values['start']:raise HTTPException(400,'Revise la fecha de ingreso')
    if _linked_accounting():
        from ..core.payroll_benefits import balance
        try:
            vacation=balance(db,profile,row.termination_date)
            values['vacation_days'],values['vacation_amount']=vacation['days'],vacation['amount']
        except ValueError as exc:
            db.rollback()
            return RedirectResponse(f'/payroll/settlements?branch_id={row.branch_id}&error='+quote_plus(str(exc)),303)
    for field in ('service_days','vacation_days','vacation_amount','bonus_days','bonus_amount'):setattr(row,field,values[field])
    row.salary_snapshot=_money(profile.monthly_salary)
    row.seniority_days=validation.seniority(row,values)
    row.seniority_amount=_money(row.salary_snapshot/30*row.seniority_days)
    row.gross_amount=_money(row.vacation_amount+row.bonus_amount+row.seniority_amount+row.other_additions)
    review=service.read(row)
    allocated=_money(db.query(func.sum(PayrollSettlementDeduction.amount)).filter_by(settlement_id=row.id).scalar())
    manual=Decimal(review['manual_requested']) if review else max(Decimal(0),_money(row.deductions_amount)-allocated)
    service.apply(db,row,manual)
    db.commit()
    return RedirectResponse(f'/payroll/settlements?branch_id={row.branch_id}&ok=Deudas+actualizadas%3B+revise+el+saldo+y+el+pago',303)


@router.get("/payroll/settlements/{settlement_id}/report.pdf")
def settlement_report_pdf(settlement_id: int, request: Request, db: Session = Depends(get_db)):
    user=_browser_admin(request,db)
    row=db.query(PayrollSettlement).filter_by(id=settlement_id).first()
    if not row:raise HTTPException(404,'Liquidación no encontrada')
    _check_accounting_branch(db,user,row)
    from . import web
    from ..core.payroll_settlement_pdf import build
    from ..models.payroll import PayrollVacationMovement
    lines=db.query(PayrollSettlementDeduction).filter_by(settlement_id=row.id).order_by(PayrollSettlementDeduction.id).all()
    movement=db.query(PayrollVacationMovement).filter_by(settlement_id=row.id).first()
    from ..core.payroll_settlement_vacation_summary import build as vacation_summary
    from ..core.payroll_settlement_detail import build as settlement_detail
    vacation=vacation_summary(db,row)
    data=build(row,web._company_profile_payload(db),web.local_now_naive(),lines,movement,vacation,settlement_detail(db,row,vacation))
    return StreamingResponse(BytesIO(data),media_type='application/pdf',headers={'Content-Disposition':f'inline; filename="liquidacion-{row.id:06d}.pdf"','Cache-Control':'no-store'})


@router.post("/payroll/settlements/{settlement_id}/pay")
def pay_settlement(settlement_id: int, request: Request, payment_method: str = Form("EFECTIVO"), journal_id: int = Form(0), cash_bodega_id: int = Form(0), db: Session = Depends(get_db)):
    user = _browser_admin(request, db)
    payroll_ledger.lock(db)
    row = db.query(PayrollSettlement).filter(PayrollSettlement.id == settlement_id, PayrollSettlement.status == "DRAFT").with_for_update().first()
    if not row:
        return RedirectResponse("/payroll/settlements?error=Liquidacion+no+disponible", status_code=303)
    _check_accounting_branch(db,user,row)
    profile = db.query(PayrollEmployeeProfile).filter(PayrollEmployeeProfile.employee_id == row.employee_id).first()
    if _linked_accounting():
        from ..core.payroll_benefits import pay_settlement as settle_benefits
        try:
            _check_accounting_branch(db,user,row)
            settle_benefits(db,row,profile,user.email,payment_method,journal_id,db.get(Bodega,cash_bodega_id))
        except (ValueError,HTTPException) as exc:
            db.rollback()
            return RedirectResponse('/payroll/settlements?error='+quote_plus(str(getattr(exc,'detail',exc))),status_code=303)
    row.status, row.paid_by, row.paid_at = "PAID", user.email, datetime.utcnow()
    if profile:
        profile.vacation_paid_through = max(profile.vacation_paid_through or row.termination_date,row.termination_date)
        profile.bonus_paid_through = max(profile.bonus_paid_through or row.termination_date,row.termination_date)
        if row.apply_seniority:
            profile.seniority_paid_through = max(profile.seniority_paid_through or row.termination_date,row.termination_date)
        profile.active = False
    row.employee.status, row.employee.termination_date = "TERMINATED", row.termination_date
    db.commit()
    return RedirectResponse(f"/payroll/settlements?branch_id={row.branch_id}&ok=Liquidacion+pagada+y+acumulados+cerrados", status_code=303)


@router.post("/payroll/settlements/{settlement_id}/void")
def void_settlement(settlement_id: int, request: Request, reason: str = Form(...), db: Session = Depends(get_db)):
    user = _browser_admin(request, db)
    if not 5<=len(reason.strip())<=240:
        return RedirectResponse('/payroll/settlements?error=Indica+un+motivo+de+anulacion+de+5+a+240+caracteres',303)
    payroll_ledger.lock(db)
    row = db.query(PayrollSettlement).filter(PayrollSettlement.id == settlement_id, PayrollSettlement.status == "DRAFT").with_for_update().first()
    if not row:
        return RedirectResponse("/payroll/settlements?error=Solo+se+anulan+borradores", status_code=303)
    _check_accounting_branch(db,user,row)
    row.status, row.void_reason, row.voided_by, row.voided_at = "VOID", reason.strip(), user.email, datetime.utcnow()
    db.commit()
    return RedirectResponse(f"/payroll/settlements?branch_id={row.branch_id}&ok=Liquidacion+anulada", status_code=303)


@router.post('/payroll/accounting/config')
async def payroll_accounting_config(request: Request, db: Session = Depends(get_db)):
    user=_browser_admin(request,db)
    from . import web
    web._enforce_permission(request,user,'access.accounting.financial_data')
    if not _linked_accounting():raise HTTPException(404)
    form=await request.form();payroll_ledger.lock(db)
    try:
        expense=payroll_ledger.account(db,int(form.get('salary_expense_id') or 0))
        payable=payroll_ledger.account(db,int(form.get('salary_payable_id') or 0))
        if expense.tipo!='RESULTADO' or expense.naturaleza!='DEBE' or payable.tipo!='BALANCE' or payable.naturaleza!='HABER' or expense.id==payable.id:
            raise ValueError('Selecciona gasto salarial al Debe y obligación salarial al Haber')
        manual=int(form.get('manual_deduction_id') or 0) or None
        if manual:payroll_ledger.account(db,manual)
        mappings=[]
        for dtype in db.query(PayrollDeductionType).all():
            ident=int(form.get('deduction_'+str(dtype.id)) or 0) or None
            if ident:payroll_ledger.account(db,ident)
            mappings.append((dtype,ident))
        config=db.get(PayrollAccountingSetting,1)
        if not config:config=PayrollAccountingSetting(id=1,salary_expense_id=expense.id,salary_payable_id=payable.id);db.add(config)
        config.salary_expense_id=expense.id;config.salary_payable_id=payable.id;config.manual_deduction_id=manual
        config.updated_by=user.email;config.updated_at=datetime.utcnow()
        for dtype,ident in mappings:dtype.accounting_account_id=ident
        db.commit()
    except (ValueError,HTTPException) as exc:return _ledger_error(db,'',exc)
    return RedirectResponse('/payroll?ok=Cuentas+contables+de+planilla+guardadas',status_code=303)
