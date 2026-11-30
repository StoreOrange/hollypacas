import asyncio
import hashlib
import hmac
import json
import os
import re
import threading
import unicodedata
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import List, Optional
from urllib.parse import quote_plus
from uuid import uuid4

from fastapi import APIRouter, Depends, Form, Header, HTTPException, Query, Request, WebSocket, status
from fastapi.responses import RedirectResponse, StreamingResponse
from jose import JWTError, jwt
from pydantic import BaseModel, Field
from sqlalchemy import and_, or_
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from ..config import settings
from ..core.deps import get_db
from ..core.security import ALGORITHM, SECRET_KEY
from ..database import get_session_local
from ..models.attendance import (
    AttendanceDevice,
    AttendanceDeviceUser,
    AttendancePunch,
    AttendancePolicySetting,
    AttendanceDayOverride,
    AttendanceSyncCommand,
    AttendanceSyncRun,
    HRArea,
    HREmployee,
    HRPosition,
)
from ..models.user import Branch, User
from ..models.payroll import PayrollHoliday, PayrollPeriod

router = APIRouter(prefix="/api/attendance", tags=["Attendance synchronization"])
web_router = APIRouter(tags=["Attendance"])


class AttendanceSocketHub:
    def __init__(self):
        self._lock = threading.Lock()
        self._subscribers = {}

    def subscribe(self):
        loop = asyncio.get_running_loop()
        queue = asyncio.Queue()
        key = id(queue)
        with self._lock:
            self._subscribers[key] = (loop, queue)
        return key, queue

    def unsubscribe(self, key):
        with self._lock:
            self._subscribers.pop(key, None)

    def publish(self, payload):
        with self._lock:
            subscribers = list(self._subscribers.values())
        for loop, queue in subscribers:
            try:
                loop.call_soon_threadsafe(queue.put_nowait, payload)
            except RuntimeError:
                pass


attendance_socket_hub = AttendanceSocketHub()


def _socket_punch_events(after_id: int):
    """Read committed punches so WebSockets work across Gunicorn workers."""
    db = get_session_local()()
    try:
        punches = (
            db.query(AttendancePunch)
            .filter(AttendancePunch.id > after_id)
            .order_by(AttendancePunch.id.asc())
            .limit(100)
            .all()
        )
        return [
            {
                "id": punch.id,
                "occurred_at": punch.occurred_at.isoformat(timespec="seconds"),
                "date": punch.occurred_at.strftime("%d/%m/%Y"),
                "time": punch.occurred_at.strftime("%I:%M:%S %p"),
                "device_user_id": punch.device_user_id,
                "employee": punch.employee.full_name if punch.employee else "Sin vincular",
                "device": punch.device.name,
                "punch_state": punch.punch_state,
            }
            for punch in punches
        ]
    finally:
        db.close()


def _latest_punch_id():
    db = get_session_local()()
    try:
        latest = db.query(AttendancePunch.id).order_by(AttendancePunch.id.desc()).first()
        return latest[0] if latest else 0
    finally:
        db.close()


class DeviceUserIn(BaseModel):
    user_id: str = Field(min_length=1, max_length=40)
    uid: Optional[int] = None
    name: Optional[str] = Field(default=None, max_length=160)
    card_number: Optional[str] = Field(default=None, max_length=80)


class PunchIn(BaseModel):
    user_id: str = Field(min_length=1, max_length=40)
    occurred_at: datetime
    punch_state: Optional[int] = None
    verify_mode: Optional[int] = None
    work_code: Optional[str] = Field(default=None, max_length=40)


class AttendanceBatchIn(BaseModel):
    device_code: str = Field(min_length=1, max_length=50)
    device_name: str = Field(default="Reloj biometrico", max_length=120)
    model: Optional[str] = Field(default=None, max_length=80)
    serial_number: Optional[str] = Field(default=None, max_length=100)
    local_ip: Optional[str] = Field(default=None, max_length=64)
    local_port: int = Field(default=4370, ge=1, le=65535)
    users: List[DeviceUserIn] = Field(default_factory=list)
    punches: List[PunchIn] = Field(default_factory=list, max_length=10000)


def _require_sync_token(x_attendance_token: Optional[str] = Header(default=None)) -> None:
    expected = os.getenv("ATTENDANCE_SYNC_TOKEN", "").strip()
    expected_hash = settings.ATTENDANCE_SYNC_TOKEN_SHA256.strip().lower()
    if not expected and not expected_hash:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Token de sincronizacion no configurado",
        )
    supplied = (x_attendance_token or "").strip()
    valid_plain = bool(expected and supplied and hmac.compare_digest(supplied, expected))
    supplied_hash = hashlib.sha256(supplied.encode("utf-8")).hexdigest() if supplied else ""
    valid_hash = bool(expected_hash and supplied_hash and hmac.compare_digest(supplied_hash, expected_hash))
    if not valid_plain and not valid_hash:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Token de sincronizacion invalido")


def _event_key(device_code: str, punch: PunchIn) -> str:
    canonical = "|".join(
        [
            device_code.strip().lower(),
            punch.user_id.strip(),
            punch.occurred_at.isoformat(timespec="seconds"),
            str(punch.punch_state if punch.punch_state is not None else ""),
            str(punch.verify_mode if punch.verify_mode is not None else ""),
            punch.work_code or "",
        ]
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@router.get("/health", dependencies=[Depends(_require_sync_token)])
def attendance_health(db: Session = Depends(get_db)):
    return {
        "ok": True,
        "server_time": datetime.utcnow(),
        "devices": db.query(AttendanceDevice).filter(AttendanceDevice.active.is_(True)).count(),
    }


@router.get("/sync-command/{device_code}", dependencies=[Depends(_require_sync_token)])
def pending_sync_command(device_code: str, db: Session = Depends(get_db)):
    command = (
        db.query(AttendanceSyncCommand)
        .filter(
            AttendanceSyncCommand.device_code == device_code.strip().lower(),
            AttendanceSyncCommand.status == "PENDING",
        )
        .order_by(AttendanceSyncCommand.requested_at.asc())
        .first()
    )
    return {"requested": bool(command), "command_id": command.id if command else None}


@router.post("/ingest", dependencies=[Depends(_require_sync_token)])
def ingest_attendance_batch(payload: AttendanceBatchIn, db: Session = Depends(get_db)):
    now = datetime.utcnow()
    device_code = payload.device_code.strip().lower()
    device = db.query(AttendanceDevice).filter(AttendanceDevice.code == device_code).first()
    if not device:
        device = AttendanceDevice(code=device_code, name=payload.device_name)
        db.add(device)
        db.flush()

    device.name = payload.device_name
    device.model = payload.model or device.model
    device.serial_number = payload.serial_number or device.serial_number
    device.local_ip = payload.local_ip or device.local_ip
    device.local_port = payload.local_port
    device.last_seen_at = now

    sync_run = AttendanceSyncRun(device_id=device.id, received_count=len(payload.punches))
    db.add(sync_run)
    db.flush()

    links = {
        row.device_user_id: row
        for row in db.query(AttendanceDeviceUser).filter(AttendanceDeviceUser.device_id == device.id).all()
    }
    for user in payload.users:
        user_id = user.user_id.strip()
        link = links.get(user_id)
        if not link:
            link = AttendanceDeviceUser(device_id=device.id, device_user_id=user_id)
            db.add(link)
            links[user_id] = link
        link.device_uid = user.uid
        link.device_name = user.name
        link.card_number = user.card_number
        link.last_seen_at = now

    inserted = 0
    duplicates = 0
    new_events = []
    for punch in payload.punches:
        user_id = punch.user_id.strip()
        link = links.get(user_id)
        if not link:
            link = AttendanceDeviceUser(
                device_id=device.id,
                device_user_id=user_id,
                last_seen_at=now,
            )
            db.add(link)
            links[user_id] = link
        else:
            link.last_seen_at = now

        occurred_at = punch.occurred_at.replace(tzinfo=None)
        event_key = _event_key(device_code, punch)
        statement = (
            pg_insert(AttendancePunch)
            .values(
                source_event_key=event_key,
                device_id=device.id,
                device_user_id=user_id,
                employee_id=link.employee_id,
                occurred_at=occurred_at,
                punch_state=punch.punch_state,
                verify_mode=punch.verify_mode,
                work_code=punch.work_code,
                raw_payload=json.dumps(punch.model_dump(mode="json"), ensure_ascii=False),
                received_at=now,
            )
            .on_conflict_do_nothing(index_elements=["source_event_key"])
            .returning(AttendancePunch.id)
        )
        inserted_id = db.execute(statement).scalar_one_or_none()
        if inserted_id is None:
            duplicates += 1
            continue
        inserted += 1
        new_events.append(
            {
                "id": inserted_id,
                "occurred_at": occurred_at.isoformat(timespec="seconds"),
                "date": occurred_at.strftime("%d/%m/%Y"),
                "time": occurred_at.strftime("%I:%M:%S %p"),
                "device_user_id": user_id,
                "employee": link.employee.full_name if link.employee else "Sin vincular",
                "device": device.name,
                "punch_state": punch.punch_state,
            }
        )

    try:
        device.last_sync_at = now
        db.query(AttendanceSyncCommand).filter(
            AttendanceSyncCommand.device_code == device_code,
            AttendanceSyncCommand.status == "PENDING",
        ).update(
            {"status": "COMPLETED", "completed_at": now},
            synchronize_session=False,
        )
        sync_run.finished_at = now
        sync_run.status = "OK"
        sync_run.inserted_count = inserted
        sync_run.duplicate_count = duplicates
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(status_code=409, detail="Lote duplicado o inconsistente") from exc

    if new_events:
        _recalculate_open_payroll_for_holidays(
            db,
            {datetime.fromisoformat(event["occurred_at"]).date() for event in new_events},
        )
        attendance_socket_hub.publish({"type": "attendance.punches", "events": new_events})

    return {
        "ok": True,
        "device_code": device_code,
        "received": len(payload.punches),
        "inserted": inserted,
        "duplicates": duplicates,
        "device_users": len(links),
    }


def _browser_admin(request: Request, db: Session) -> User:
    token = request.cookies.get("access_token")
    if not token:
        raise HTTPException(status_code=303, headers={"Location": "/login"})
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
    except JWTError as exc:
        raise HTTPException(status_code=303, headers={"Location": "/login"}) from exc
    email = payload.get("sub")
    user = db.query(User).filter(User.email == email).first() if email else None
    if not user or not user.is_active:
        raise HTTPException(status_code=303, headers={"Location": "/login"})
    if not any(role.name == "administrador" for role in user.roles):
        raise HTTPException(status_code=403, detail="Acceso denegado")
    return user


def _recalculate_open_payroll_for_holidays(db: Session, work_dates: set[date]) -> None:
    """Actualiza planillas abiertas cuando llegan marcas de un feriado."""
    if not work_dates:
        return
    holiday_dates = {
        row[0]
        for row in db.query(PayrollHoliday.holiday_date).filter(
            PayrollHoliday.holiday_date.in_(work_dates),
            PayrollHoliday.paid.is_(True),
        ).all()
    }
    if not holiday_dates:
        return
    periods = db.query(PayrollPeriod).filter(
        PayrollPeriod.status != "CLOSED",
        PayrollPeriod.date_from <= max(holiday_dates),
        PayrollPeriod.date_to >= min(holiday_dates),
    ).all()
    from .payroll import _calculate_period_records
    for period in periods:
        if any(period.date_from <= holiday_date <= period.date_to for holiday_date in holiday_dates):
            _calculate_period_records(db, period)


@web_router.get("/attendance")
def attendance_page(
    request: Request,
    punch_date: str = Query(""),
    punch_search: str = Query(""),
    db: Session = Depends(get_db),
):
    user = _browser_admin(request, db)
    punch_query = (
        db.query(AttendancePunch)
        .outerjoin(HREmployee, HREmployee.id == AttendancePunch.employee_id)
        .outerjoin(
            AttendanceDeviceUser,
            and_(
                AttendanceDeviceUser.device_id == AttendancePunch.device_id,
                AttendanceDeviceUser.device_user_id == AttendancePunch.device_user_id,
            ),
        )
    )
    selected_punch_date = None
    if punch_date.strip():
        try:
            selected_punch_date = date.fromisoformat(punch_date)
        except ValueError:
            selected_punch_date = None
    if selected_punch_date:
        punch_start = datetime.combine(selected_punch_date, time.min)
        punch_query = punch_query.filter(
            AttendancePunch.occurred_at >= punch_start,
            AttendancePunch.occurred_at < punch_start + timedelta(days=1),
        )
    normalized_punch_search = punch_search.strip()
    if normalized_punch_search:
        pattern = f"%{normalized_punch_search}%"
        punch_query = punch_query.filter(
            or_(
                AttendancePunch.device_user_id.ilike(pattern),
                HREmployee.full_name.ilike(pattern),
                HREmployee.employee_code.ilike(pattern),
                AttendanceDeviceUser.device_name.ilike(pattern),
            )
        )
    punches = punch_query.order_by(AttendancePunch.occurred_at.desc()).limit(100).all()
    return request.app.state.templates.TemplateResponse(
        "attendance.html",
        {
            "request": request,
            "user": user,
            "areas": db.query(HRArea).order_by(HRArea.name).all(),
            "positions": db.query(HRPosition).order_by(HRPosition.name).all(),
            "employees": db.query(HREmployee).order_by(HREmployee.full_name).all(),
            "devices": db.query(AttendanceDevice).order_by(AttendanceDevice.name).all(),
            "device_users": db.query(AttendanceDeviceUser).order_by(AttendanceDeviceUser.device_name).all(),
            "branches": db.query(Branch).filter(Branch.activo.is_(True)).order_by(Branch.name).all(),
            "punches": punches,
            "punch_date": punch_date,
            "punch_search": normalized_punch_search,
        },
    )


def _duration_label(total_minutes: int) -> str:
    total_minutes = max(0, int(total_minutes or 0))
    hours, minutes = divmod(total_minutes, 60)
    return f"{hours:02d}:{minutes:02d}"


def _attendance_day_bounds(punches):
    """Resuelve entrada/salida respetando tipos explícitos de marcas manuales."""
    ordered = sorted(punches, key=lambda punch: punch.occurred_at)
    manual_entries = [punch.occurred_at for punch in ordered if punch.work_code == "MANUAL_ENTRY"]
    manual_exits = [punch.occurred_at for punch in ordered if punch.work_code == "MANUAL_EXIT"]
    generic = [punch.occurred_at for punch in ordered if punch.work_code not in {"MANUAL_ENTRY", "MANUAL_EXIT"}]
    entry = min(manual_entries) if manual_entries else (generic[0] if generic else None)
    if manual_exits:
        exit_at = max(manual_exits)
    elif len(generic) >= 2:
        exit_at = generic[-1]
    elif manual_entries and generic and generic[-1] > entry:
        exit_at = generic[-1]
    else:
        exit_at = None
    return entry, exit_at


def _unique_catalog_code(db: Session, model, name: str) -> str:
    normalized = (
        unicodedata.normalize("NFKD", name.strip().lower())
        .encode("ascii", "ignore")
        .decode("ascii")
    )
    base = re.sub(r"[^a-z0-9]+", "_", normalized).strip("_")[:32] or "registro"
    candidate = base
    suffix = 2
    while db.query(model.id).filter(model.code == candidate).first():
        candidate = f"{base[:27]}_{suffix}"
        suffix += 1
    return candidate


@web_router.get("/attendance/control")
def attendance_control_page(
    request: Request,
    date_from: str = Query(""),
    date_to: str = Query(""),
    area_id: str = Query(""),
    search: str = Query(""),
    db: Session = Depends(get_db),
):
    user = _browser_admin(request, db)
    from ..core.utils import local_now_naive
    from ..core.attendance_absences import missing_minutes
    from . import web
    linked_absences = web._is_pacasholl_company()
    now_local = local_now_naive()
    today = now_local.date() if linked_absences else date.today()
    try:
        selected_date_from = date.fromisoformat(date_from) if date_from.strip() else today
    except ValueError:
        selected_date_from = today
    try:
        selected_date_to = date.fromisoformat(date_to) if date_to.strip() else selected_date_from
    except ValueError:
        selected_date_to = selected_date_from
    if selected_date_to < selected_date_from:
        selected_date_from, selected_date_to = selected_date_to, selected_date_from
    range_days = (selected_date_to - selected_date_from).days + 1
    range_limited = range_days > 31
    if range_limited:
        selected_date_to = selected_date_from + timedelta(days=30)
        range_days = 31
    report_dates = [selected_date_from + timedelta(days=offset) for offset in range(range_days)]
    start_at = datetime.combine(selected_date_from, time.min)
    end_at = datetime.combine(selected_date_to + timedelta(days=1), time.min)
    policy = db.query(AttendancePolicySetting).order_by(AttendancePolicySetting.id).first()
    if not policy:
        policy = AttendancePolicySetting()
    expected_minutes = max(1, int(policy.expected_daily_minutes or 480))
    break_minutes = max(0, int(policy.break_minutes or 0))
    break_after_minutes = max(0, int(policy.break_after_minutes or 0))
    saturday_span_minutes = (
        policy.saturday_overtime_start.hour * 60
        + policy.saturday_overtime_start.minute
        - policy.weekday_start.hour * 60
        - policy.weekday_start.minute
    )
    saturday_scheduled_break = break_minutes if saturday_span_minutes >= break_after_minutes else 0
    saturday_expected_minutes = max(1, saturday_span_minutes - saturday_scheduled_break)
    selected_area_id = int(area_id) if area_id.strip().isdigit() else None

    employee_query = db.query(HREmployee).filter(HREmployee.status == "ACTIVE")
    if selected_area_id:
        employee_query = employee_query.filter(HREmployee.area_id == selected_area_id)
    normalized_search = search.strip()
    if normalized_search:
        employee_query = employee_query.filter(
            HREmployee.full_name.ilike(f"%{normalized_search}%")
            | HREmployee.employee_code.ilike(f"%{normalized_search}%")
        )
    employees = employee_query.order_by(HREmployee.full_name).all()
    employee_ids = [employee.id for employee in employees]

    punches_by_employee_date = {}
    overrides_by_employee_date = {}
    holidays_by_branch_date = {
        (row.branch_id, row.holiday_date): row
        for row in db.query(PayrollHoliday).filter(
            PayrollHoliday.holiday_date >= selected_date_from,
            PayrollHoliday.holiday_date <= selected_date_to,
            PayrollHoliday.paid.is_(True),
        ).all()
    }
    if employee_ids:
        punches = (
            db.query(AttendancePunch)
            .filter(
                AttendancePunch.employee_id.in_(employee_ids),
                AttendancePunch.occurred_at >= start_at,
                AttendancePunch.occurred_at < end_at,
            )
            .order_by(AttendancePunch.occurred_at.asc())
            .all()
        )
        for punch in punches:
            key = (punch.employee_id, punch.occurred_at.date())
            punches_by_employee_date.setdefault(key, []).append(punch)
        overrides_by_employee_date = {
            (row.employee_id, row.work_date): row
            for row in db.query(AttendanceDayOverride).filter(
                AttendanceDayOverride.employee_id.in_(employee_ids),
                AttendanceDayOverride.work_date >= selected_date_from,
                AttendanceDayOverride.work_date <= selected_date_to,
            ).all()
        }

    profiles = {}
    vacation_dates = {}
    if linked_absences and employee_ids:
        from ..models.payroll import PayrollEmployeeProfile
        from ..core.payroll_benefits import rest_dates
        profiles = {row.employee_id: row for row in db.query(PayrollEmployeeProfile).filter(PayrollEmployeeProfile.employee_id.in_(employee_ids)).all()}
        vacation_dates = {employee.id: rest_dates(db, employee.id, selected_date_from, selected_date_to) for employee in employees}
    groups = {}
    totals = {"employees": len(employees), "employee_days": len(employees) * range_days, "present": 0, "pending": 0, "absent": 0, "justified": 0, "overtime_minutes": 0}
    for employee in employees:
        area_name = employee.area.name if employee.area else "Sin area asignada"
        group = groups.setdefault(area_name, {"name": area_name, "rows": []})
        branch_identity = f"{employee.branch.code} {employee.branch.name}".lower() if employee.branch else ""
        is_esteli_employee = "estel" in branch_identity
        for report_date in report_dates:
            employee_punches = punches_by_employee_date.get((employee.id, report_date), [])
            day_override = overrides_by_employee_date.get((employee.id, report_date))
            entry, exit_at = _attendance_day_bounds(employee_punches)
            worked_minutes = 0
            overtime_minutes = 0
            early_overtime_minutes = 0
            early_overtime_candidate = 0
            late_minutes = 0
            regular_minutes = 0
            overtime_detail = "Sin salida para calcular"
            weekday = report_date.weekday()
            day_expected_minutes = saturday_expected_minutes if weekday == 5 else expected_minutes
            holiday = holidays_by_branch_date.get((employee.branch_id, report_date)) or holidays_by_branch_date.get((None, report_date))
            absence_minutes = 0
            protected_day = None
            if linked_absences:
                profile = profiles.get(employee.id)
                absence_minutes = missing_minutes(report_date, now=now_local, policy=policy, branch=employee.branch,
                    employee_start=(profile.contract_start if profile else None) or employee.hire_date,
                    employee_end=employee.termination_date, has_punches=bool(employee_punches), holiday=bool(holiday),
                    vacation=report_date in vacation_dates.get(employee.id, set()), override=day_override)
                late_minutes = absence_minutes
                employee_start = (profile.contract_start if profile else None) or employee.hire_date
                if not employee_punches and not is_esteli_employee:
                    cutoff = policy.saturday_overtime_start if weekday == 5 else policy.weekday_overtime_start
                    if (employee_start and report_date < employee_start) or (employee.termination_date and report_date > employee.termination_date):
                        protected_day = "Fuera de período laboral"
                    elif report_date in vacation_dates.get(employee.id, set()):
                        protected_day = "Vacaciones autorizadas"
                    elif report_date > today or (report_date == today and now_local.time() < cutoff):
                        protected_day = "Jornada pendiente"
                    elif holiday:
                        protected_day = "Feriado / descanso"
            is_esteli_auto = is_esteli_employee and not entry and not exit_at and weekday != 6 and report_date <= date.today()
            if holiday:
                if weekday == 6 and policy.sunday_all_day_overtime:
                    extra_rule = "domingo: toda la jornada"
                elif weekday == 5:
                    extra_rule = f"extra después de {policy.saturday_overtime_start.strftime('%I:%M %p')}"
                else:
                    extra_rule = f"extra después de {policy.weekday_overtime_start.strftime('%I:%M %p')}"
                overtime_rule = f"Feriado: 1 día adicional · {extra_rule}"
            elif is_esteli_auto:
                overtime_rule = "Estelí: jornada automática sin reloj"
            elif weekday == 6 and policy.sunday_all_day_overtime:
                overtime_rule = "Domingo: toda la jornada"
            elif weekday == 5:
                overtime_rule = f"Sabado despues de {policy.saturday_overtime_start.strftime('%I:%M %p')}"
            else:
                overtime_rule = f"Lun-Vie despues de {policy.weekday_overtime_start.strftime('%I:%M %p')}"
            if entry and weekday <= 5 and not holiday:
                expected_entry = datetime.combine(report_date, policy.weekday_start)
                entry_delay = max(0, int((entry - expected_entry).total_seconds() // 60))
                if entry_delay > int(policy.entry_grace_minutes or 0) and not (day_override and (day_override.waive_lateness or day_override.full_day_justified)):
                    justified_minutes = int(day_override.justified_minutes or 0) if day_override else 0
                    late_minutes = max(0, entry_delay - justified_minutes)
            if entry and exit_at:
                gross_minutes = max(0, int((exit_at - entry).total_seconds() // 60))
                applied_break = break_minutes if gross_minutes >= break_after_minutes else 0
                worked_minutes = max(0, gross_minutes - applied_break)
                if weekday == 6 and policy.sunday_all_day_overtime:
                    overtime_minutes = 0 if day_override and day_override.exclude_overtime else worked_minutes
                    overtime_detail = f"{entry.strftime('%I:%M %p')} - {exit_at.strftime('%I:%M %p')} (jornada dominical)"
                elif weekday == 5:
                    overtime_start = datetime.combine(report_date, policy.saturday_overtime_start)
                    effective_start = max(entry, overtime_start)
                    candidate_overtime = max(0, int((exit_at - effective_start).total_seconds() // 60))
                    overtime_minutes = candidate_overtime if candidate_overtime > int(policy.saturday_overtime_grace_minutes or 0) and not (day_override and day_override.exclude_overtime) else 0
                    overtime_detail = (
                        f"{effective_start.strftime('%I:%M %p')} - {exit_at.strftime('%I:%M %p')}"
                        if overtime_minutes else "No alcanzo el inicio de tiempo extra"
                    )
                elif weekday <= 4:
                    overtime_start = datetime.combine(report_date, policy.weekday_overtime_start)
                    effective_start = max(entry, overtime_start)
                    candidate_overtime = max(0, int((exit_at - effective_start).total_seconds() // 60))
                    overtime_minutes = candidate_overtime if candidate_overtime > int(policy.weekday_overtime_grace_minutes or 0) and not (day_override and day_override.exclude_overtime) else 0
                    overtime_detail = (
                        f"{effective_start.strftime('%I:%M %p')} - {exit_at.strftime('%I:%M %p')}"
                        if overtime_minutes else "No alcanzo el inicio de tiempo extra"
                    )
                if weekday <= 5:
                    expected_entry = datetime.combine(report_date, policy.weekday_start)
                    early_overtime_candidate = max(0, int((expected_entry - entry).total_seconds() // 60))
                    if early_overtime_candidate and day_override and day_override.authorize_early_overtime and not day_override.exclude_overtime:
                        early_overtime_minutes = early_overtime_candidate
                        overtime_minutes += early_overtime_minutes
                        early_detail = f"{entry.strftime('%I:%M %p')} - {policy.weekday_start.strftime('%I:%M %p')} autorizado manualmente"
                        overtime_detail = f"{overtime_detail} · Entrada anticipada: {early_detail}"
                if day_override and day_override.exclude_overtime:
                    overtime_detail = "Tiempo extra excluido manualmente para esta jornada"
                regular_minutes = max(0, worked_minutes - overtime_minutes)
                totals["present"] += 1
            elif entry or exit_at:
                totals["pending"] += 1
            else:
                if is_esteli_auto:
                    worked_minutes = day_expected_minutes
                    regular_minutes = day_expected_minutes
                    overtime_detail = "Jornada completa justificada automáticamente; sucursal sin reloj asignado"
                    totals["justified"] += 1
                elif protected_day == "Jornada pendiente":
                    totals["pending"] += 1
                elif protected_day or weekday == 6 or (day_override and day_override.full_day_justified):
                    totals["justified"] += 1
                else:
                    totals["absent"] += 1
            totals["overtime_minutes"] += overtime_minutes

            if protected_day:
                status_label, status_class = protected_day, "info"
            elif absence_minutes:
                status_label, status_class = "Ausencia sin marcadas", "danger"
            elif not entry and exit_at:
                status_label, status_class = "Entrada pendiente", "warning"
            elif is_esteli_auto:
                status_label, status_class = "Jornada completa automática", "success"
            elif not entry and weekday == 6:
                status_label, status_class = "Domingo / descanso", "info"
            elif not entry and day_override and day_override.full_day_justified:
                status_label, status_class = "Ausencia justificada", "success"
            elif not entry:
                status_label, status_class = "Sin marcadas", "secondary"
            elif not exit_at:
                status_label, status_class = "Salida pendiente", "warning"
            elif overtime_minutes > 0:
                status_label, status_class = "Tiempo extra", "success"
            elif worked_minutes < day_expected_minutes:
                status_label, status_class = "Jornada parcial", "info"
            else:
                status_label, status_class = "Jornada completa", "primary"

            group["rows"].append(
                {
                    "date": report_date,
                    "employee": employee,
                    "entry": entry,
                    "exit": exit_at,
                    "punch_count": len(employee_punches),
                    "worked_label": _duration_label(worked_minutes) if exit_at else "--:--",
                    "regular_label": _duration_label(regular_minutes) if exit_at else "--:--",
                    "overtime_label": _duration_label(overtime_minutes),
                    "overtime_minutes": overtime_minutes,
                    "early_overtime_minutes": early_overtime_minutes,
                    "early_overtime_candidate": early_overtime_candidate,
                    "late_minutes": late_minutes,
                    "late_label": _duration_label(late_minutes),
                    "day_override": day_override,
                    "justification_label": (
                        "Estelí · sin reloj"
                        if is_esteli_auto
                        else "Domingo automático"
                        if not entry and not exit_at and weekday == 6
                        else "Día completo"
                        if day_override and day_override.full_day_justified
                        else _duration_label(day_override.justified_minutes)
                        if day_override and day_override.justified_minutes
                        else None
                    ),
                    "overtime_rule": overtime_rule,
                    "overtime_detail": overtime_detail,
                    "status_label": status_label,
                    "status_class": status_class,
                    "holiday": holiday,
                    "is_sunday_rest": not entry and not exit_at and weekday == 6,
                    "is_esteli_auto": is_esteli_auto,
                }
            )

    unlinked_count = (
        db.query(AttendancePunch)
        .filter(
            AttendancePunch.employee_id.is_(None),
            AttendancePunch.occurred_at >= start_at,
            AttendancePunch.occurred_at < end_at,
        )
        .count()
    )
    return request.app.state.templates.TemplateResponse(
        "attendance_control.html",
        {
            "request": request,
            "user": user,
            "selected_date_from": selected_date_from,
            "selected_date_to": selected_date_to,
            "range_days": range_days,
            "range_limited": range_limited,
            "selected_area_id": selected_area_id,
            "search": normalized_search,
            "areas": db.query(HRArea).filter(HRArea.active.is_(True)).order_by(HRArea.name).all(),
            "groups": sorted(groups.values(), key=lambda item: item["name"]),
            "totals": totals,
            "total_overtime_label": _duration_label(totals["overtime_minutes"]),
            "expected_minutes": expected_minutes,
            "expected_label": _duration_label(expected_minutes),
            "break_minutes": break_minutes,
            "break_after_minutes": break_after_minutes,
            "unlinked_count": unlinked_count,
            "policy": policy,
        },
    )


@web_router.post("/attendance/control/day-override")
def update_attendance_day_override(
    request: Request,
    employee_id: int = Form(...),
    work_date: date = Form(...),
    action: str = Form(...),
    date_from: str = Form(""),
    date_to: str = Form(""),
    area_id: str = Form(""),
    search: str = Form(""),
    justified_hours: str = Form(""),
    full_day: Optional[str] = Form(None),
    reason: str = Form(""),
    db: Session = Depends(get_db),
):
    user = _browser_admin(request, db)
    employee = db.query(HREmployee).filter(HREmployee.id == employee_id).first()
    if not employee:
        raise HTTPException(404, "Empleado no encontrado")
    if db.query(PayrollPeriod.id).filter(
        PayrollPeriod.status == "CLOSED",
        PayrollPeriod.date_from <= work_date,
        PayrollPeriod.date_to >= work_date,
        or_(PayrollPeriod.branch_id.is_(None), PayrollPeriod.branch_id == employee.branch_id),
    ).first():
        raise HTTPException(409, "La planilla de esta fecha está cerrada y no admite cambios")
    override = db.query(AttendanceDayOverride).filter(
        AttendanceDayOverride.employee_id == employee_id,
        AttendanceDayOverride.work_date == work_date,
    ).first()
    if not override:
        override = AttendanceDayOverride(employee_id=employee_id, work_date=work_date)
        db.add(override)
    if action == "exclude_overtime":
        override.exclude_overtime = True
    elif action == "restore_overtime":
        override.exclude_overtime = False
    elif action == "waive_lateness":
        override.waive_lateness = True
    elif action == "restore_lateness":
        override.waive_lateness = False
    elif action == "justify":
        if len(reason.strip()) < 3:
            raise HTTPException(400, "Debe indicar el motivo de la justificación")
        is_full_day = full_day == "on"
        try:
            minutes = int((Decimal(justified_hours or "0") * 60).quantize(Decimal("1")))
        except Exception:
            raise HTTPException(400, "Cantidad de horas no válida")
        if not is_full_day and not 1 <= minutes <= 24 * 60:
            raise HTTPException(400, "Indique las horas justificadas o seleccione día completo")
        override.full_day_justified = is_full_day
        override.justified_minutes = 0 if is_full_day else minutes
        override.note = reason.strip()
    elif action == "clear_justification":
        override.full_day_justified = False
        override.justified_minutes = 0
        override.note = None
    elif action == "authorize_early_overtime":
        if len(reason.strip()) < 3:
            raise HTTPException(400, "Debe indicar el motivo para autorizar el tiempo extra de entrada")
        override.authorize_early_overtime = True
        override.early_overtime_note = reason.strip()
    elif action == "remove_early_overtime":
        override.authorize_early_overtime = False
        override.early_overtime_note = None
    else:
        raise HTTPException(400, "Acción no válida")
    override.updated_by = user.email
    override.updated_at = datetime.utcnow()
    db.flush()
    if not override.exclude_overtime and not override.waive_lateness and not override.full_day_justified and not override.justified_minutes and not override.authorize_early_overtime:
        db.delete(override)
    db.flush()
    open_periods = db.query(PayrollPeriod).filter(
        PayrollPeriod.status != "CLOSED",
        PayrollPeriod.date_from <= work_date,
        PayrollPeriod.date_to >= work_date,
        or_(PayrollPeriod.branch_id.is_(None), PayrollPeriod.branch_id == employee.branch_id),
    ).all()
    if open_periods:
        from .payroll import _calculate_period_records
        for period in open_periods:
            _calculate_period_records(db, period)
        db.commit()
    else:
        db.commit()
    params = [f"date_from={quote_plus(date_from)}", f"date_to={quote_plus(date_to)}"]
    if area_id:
        params.append(f"area_id={quote_plus(area_id)}")
    if search:
        params.append(f"search={quote_plus(search)}")
    if action == "authorize_early_overtime":
        params.append("ok=Tiempo+extra+de+entrada+autorizado+y+planilla+recalculada")
    elif action == "remove_early_overtime":
        params.append("ok=Tiempo+extra+de+entrada+retirado+y+planilla+recalculada")
    return RedirectResponse(f"/attendance/control?{'&'.join(params)}", status_code=303)


@web_router.post("/attendance/control/manual-punch")
def create_manual_attendance_punch(
    request: Request,
    employee_id: int = Form(...),
    work_date: date = Form(...),
    punch_type: str = Form(...),
    punch_time: str = Form(...),
    reason: str = Form(..., min_length=3),
    date_from: str = Form(""),
    date_to: str = Form(""),
    area_id: str = Form(""),
    search: str = Form(""),
    db: Session = Depends(get_db),
):
    user = _browser_admin(request, db)
    employee = db.query(HREmployee).filter(HREmployee.id == employee_id, HREmployee.status == "ACTIVE").first()
    if not employee:
        raise HTTPException(404, "Empleado activo no encontrado")
    normalized_type = punch_type.strip().upper()
    if normalized_type not in {"ENTRY", "EXIT"}:
        raise HTTPException(400, "Seleccione si la marcada corresponde a entrada o salida")
    try:
        occurred_at = datetime.combine(work_date, time.fromisoformat(punch_time))
    except ValueError as exc:
        raise HTTPException(400, "Hora manual no válida") from exc
    if occurred_at > datetime.now():
        raise HTTPException(400, "No se permiten marcadas manuales en el futuro")
    closed_period = db.query(PayrollPeriod.id).filter(
        PayrollPeriod.status == "CLOSED",
        PayrollPeriod.date_from <= work_date,
        PayrollPeriod.date_to >= work_date,
        or_(PayrollPeriod.branch_id.is_(None), PayrollPeriod.branch_id == employee.branch_id),
    ).first()
    if closed_period:
        raise HTTPException(409, "La planilla de esta fecha está cerrada y no admite nuevas marcadas")
    duplicate = db.query(AttendancePunch.id).filter(
        AttendancePunch.employee_id == employee.id,
        AttendancePunch.occurred_at == occurred_at,
    ).first()
    if duplicate:
        raise HTTPException(409, "Ya existe una marcada del empleado exactamente a esa hora")

    device_code = f"MANUAL-{employee.branch_id or 0}"
    device = db.query(AttendanceDevice).filter(AttendanceDevice.code == device_code).first()
    if not device:
        branch_name = employee.branch.name if employee.branch else "General"
        device = AttendanceDevice(code=device_code, name=f"Marcadas manuales · {branch_name}", model="Registro administrativo", branch_id=employee.branch_id, active=True)
        db.add(device)
        db.flush()
    work_code = f"MANUAL_{normalized_type}"
    punch = AttendancePunch(
        source_event_key=f"manual:{uuid4().hex}",
        device_id=device.id,
        device_user_id=employee.employee_code,
        employee_id=employee.id,
        occurred_at=occurred_at,
        punch_state=0 if normalized_type == "ENTRY" else 1,
        verify_mode=-1,
        work_code=work_code,
        raw_payload=json.dumps({"source": "manual", "type": normalized_type, "reason": reason.strip(), "created_by": user.email}, ensure_ascii=False),
    )
    existing_day_punches = db.query(AttendancePunch).filter(
        AttendancePunch.employee_id == employee.id,
        AttendancePunch.occurred_at >= datetime.combine(work_date, time.min),
        AttendancePunch.occurred_at < datetime.combine(work_date + timedelta(days=1), time.min),
    ).all()
    resolved_entry, resolved_exit = _attendance_day_bounds([*existing_day_punches, punch])
    if resolved_entry and resolved_exit and resolved_exit <= resolved_entry:
        raise HTTPException(400, "La salida debe ser posterior a la entrada registrada")
    db.add(punch)
    db.commit()
    db.refresh(punch)
    _recalculate_open_payroll_for_holidays(db, {work_date})
    attendance_socket_hub.publish({"type": "attendance.punches", "events": [{"id": punch.id, "occurred_at": punch.occurred_at.isoformat(timespec="seconds"), "date": punch.occurred_at.strftime("%d/%m/%Y"), "time": punch.occurred_at.strftime("%I:%M:%S %p"), "device_user_id": punch.device_user_id, "employee": employee.full_name, "device": device.name, "punch_state": punch.punch_state}]})
    params = [f"date_from={quote_plus(date_from or work_date.isoformat())}", f"date_to={quote_plus(date_to or work_date.isoformat())}", "ok=Marcada+manual+registrada+y+calculos+actualizados"]
    if area_id:
        params.append(f"area_id={quote_plus(area_id)}")
    if search:
        params.append(f"search={quote_plus(search)}")
    return RedirectResponse(f"/attendance/control?{'&'.join(params)}", status_code=303)


@web_router.get("/attendance/control/pdf")
def attendance_control_pdf(
    request: Request,
    date_from: str = Query(""),
    date_to: str = Query(""),
    area_id: str = Query(""),
    search: str = Query(""),
    db: Session = Depends(get_db),
):
    from io import BytesIO
    from xml.sax.saxutils import escape

    from reportlab.lib import colors
    from reportlab.lib.enums import TA_CENTER
    from reportlab.lib.pagesizes import landscape, legal
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    # Reutiliza el mismo calculo de la vista web para que filtros, horas y
    # estados coincidan exactamente con lo mostrado en pantalla.
    page_response = attendance_control_page(request, date_from, date_to, area_id, search, db)
    data = page_response.context
    buffer = BytesIO()
    start = data["selected_date_from"]
    end = data["selected_date_to"]
    doc = SimpleDocTemplate(
        buffer,
        pagesize=landscape(legal),
        leftMargin=9 * mm,
        rightMargin=9 * mm,
        topMargin=10 * mm,
        bottomMargin=10 * mm,
        title=f"Control de entradas y salidas {start:%d-%m-%Y} al {end:%d-%m-%Y}",
        author="Hollywood Pacas",
    )
    styles = getSampleStyleSheet()
    title_style = ParagraphStyle("AttendanceTitle", parent=styles["Title"], fontName="Helvetica-Bold", fontSize=15, leading=18, textColor=colors.HexColor("#172554"), alignment=TA_CENTER)
    small_style = ParagraphStyle("AttendanceSmall", parent=styles["BodyText"], fontSize=6.5, leading=8)
    selected_area = next((area.name for area in data["areas"] if area.id == data["selected_area_id"]), "Todas las areas")
    employee_filter = data["search"] or "Todos los empleados"
    story = [
        Paragraph("HOLLYWOOD PACAS", title_style),
        Paragraph("Control de entradas y salidas", ParagraphStyle("AttendanceSubtitle", parent=title_style, fontSize=11, leading=14)),
        Paragraph(f"Periodo: {start:%d/%m/%Y} al {end:%d/%m/%Y} · Generado: {datetime.now():%d/%m/%Y %I:%M %p}", ParagraphStyle("AttendanceMeta", parent=small_style, alignment=TA_CENTER, fontSize=7.5)),
        Paragraph(f"Filtros: {escape(selected_area)} · {escape(employee_filter)}", ParagraphStyle("AttendanceFilters", parent=small_style, alignment=TA_CENTER, fontSize=7)),
        Spacer(1, 4 * mm),
    ]
    totals = data["totals"]
    summary = Table(
        [["Empleados", "Dias", "Completas", "Pendientes", "Justificadas", "Sin marcadas", "Horas extra"], [str(totals["employees"]), str(data["range_days"]), str(totals["present"]), str(totals["pending"]), str(totals["justified"]), str(totals["absent"]), data["total_overtime_label"]]],
        colWidths=[44 * mm] * 7,
    )
    summary.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#172554")), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white), ("FONTNAME", (0, 0), (-1, -1), "Helvetica-Bold"), ("ALIGN", (0, 0), (-1, -1), "CENTER"), ("GRID", (0, 0), (-1, -1), .35, colors.HexColor("#94a3b8")), ("FONTSIZE", (0, 0), (-1, -1), 7), ("TOPPADDING", (0, 0), (-1, -1), 4), ("BOTTOMPADDING", (0, 0), (-1, -1), 4)]))
    story.extend([summary, Spacer(1, 4 * mm)])
    policy = data["policy"]
    story.extend([
        Paragraph(f"Politica: lunes a viernes despues de {policy.weekday_overtime_start:%I:%M %p} con {policy.weekday_overtime_grace_minutes} min de tolerancia; sabado despues de {policy.saturday_overtime_start:%I:%M %p} con {policy.saturday_overtime_grace_minutes} min; domingo, toda la jornada neta.", small_style),
        Spacer(1, 3 * mm),
    ])
    headers = ["Fecha", "Codigo", "Empleado", "Cargo", "Entrada", "Salida", "Marc.", "Total", "Regular", "Extra", "Estado"]
    widths = [20, 22, 48, 37, 28, 28, 14, 22, 22, 22, 31]
    for group in data["groups"]:
        story.append(Paragraph(f"Area: {group['name']} ({len(group['rows'])})", ParagraphStyle("AttendanceArea", parent=styles["Heading3"], fontSize=9, leading=11, textColor=colors.HexColor("#1d4ed8"), spaceBefore=5, spaceAfter=3)))
        rows = [headers]
        for row in group["rows"]:
            rows.append([
                row["date"].strftime("%d/%m/%Y"),
                row["employee"].employee_code,
                Paragraph(escape(row["employee"].full_name), small_style),
                Paragraph(escape(row["employee"].position.name) if row["employee"].position else "-", small_style),
                row["entry"].strftime("%I:%M:%S %p") if row["entry"] else "--:--",
                row["exit"].strftime("%I:%M:%S %p") if row["exit"] else "--:--",
                str(row["punch_count"]),
                row["worked_label"],
                row["regular_label"],
                row["overtime_label"],
                Paragraph(escape(row["status_label"]), small_style),
            ])
        table = Table(rows, colWidths=[value * mm for value in widths], repeatRows=1)
        table.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1e3a8a")), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white), ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"), ("FONTSIZE", (0, 0), (-1, -1), 6.3), ("GRID", (0, 0), (-1, -1), .25, colors.HexColor("#cbd5e1")), ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f8fafc")]), ("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("ALIGN", (0, 0), (1, -1), "CENTER"), ("ALIGN", (4, 1), (-1, -1), "CENTER"), ("TOPPADDING", (0, 0), (-1, -1), 3), ("BOTTOMPADDING", (0, 0), (-1, -1), 3)]))
        story.extend([table, Spacer(1, 3 * mm)])
    if not data["groups"]:
        story.append(Paragraph("No hay empleados para los filtros seleccionados.", styles["BodyText"]))
    doc.build(story)
    buffer.seek(0)
    filename = f"control_entradas_salidas_{start:%Y%m%d}_{end:%Y%m%d}.pdf"
    return StreamingResponse(buffer, media_type="application/pdf", headers={"Content-Disposition": f'inline; filename="{filename}"'})


@web_router.post("/attendance/areas")
def create_area(
    request: Request,
    name: str = Form(..., min_length=1),
    db: Session = Depends(get_db),
):
    _browser_admin(request, db)
    clean_name = name.strip()
    db.add(HRArea(code=_unique_catalog_code(db, HRArea, clean_name), name=clean_name))
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        return RedirectResponse("/attendance?error=Area+duplicada", status_code=303)
    return RedirectResponse("/attendance?ok=Area+creada", status_code=303)


@web_router.post("/attendance/positions")
def create_position(
    request: Request,
    name: str = Form(..., min_length=1),
    db: Session = Depends(get_db),
):
    _browser_admin(request, db)
    clean_name = name.strip()
    db.add(HRPosition(code=_unique_catalog_code(db, HRPosition, clean_name), name=clean_name))
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        return RedirectResponse("/attendance?error=Cargo+duplicado", status_code=303)
    return RedirectResponse("/attendance?ok=Cargo+creado", status_code=303)


@web_router.post("/data/attendance-policy")
def update_attendance_policy(
    request: Request,
    weekday_overtime_start: str = Form(...),
    saturday_overtime_start: str = Form(...),
    sunday_all_day_overtime: Optional[str] = Form(None),
    expected_daily_minutes: int = Form(..., ge=1, le=1440),
    break_minutes: int = Form(..., ge=0, le=480),
    break_after_minutes: int = Form(..., ge=0, le=1440),
    weekday_start: str = Form("08:00"),
    entry_grace_minutes: int = Form(20, ge=0, le=180),
    weekday_overtime_grace_minutes: int = Form(15, ge=0, le=180),
    saturday_overtime_grace_minutes: int = Form(15, ge=0, le=180),
    db: Session = Depends(get_db),
):
    user = _browser_admin(request, db)
    try:
        weekday_start = time.fromisoformat(weekday_overtime_start)
        saturday_start = time.fromisoformat(saturday_overtime_start)
        regular_start = time.fromisoformat(weekday_start)
    except ValueError:
        return RedirectResponse("/data?policy_error=Horario+invalido", status_code=303)
    policy = db.query(AttendancePolicySetting).order_by(AttendancePolicySetting.id).first()
    if not policy:
        policy = AttendancePolicySetting()
        db.add(policy)
    policy.weekday_overtime_start = weekday_start
    policy.saturday_overtime_start = saturday_start
    policy.sunday_all_day_overtime = sunday_all_day_overtime == "on"
    policy.expected_daily_minutes = expected_daily_minutes
    policy.break_minutes = break_minutes
    policy.break_after_minutes = break_after_minutes
    policy.weekday_start = regular_start
    policy.entry_grace_minutes = entry_grace_minutes
    # Se conserva el valor legado para compatibilidad con conectores/versiones
    # anteriores; los cálculos actuales usan las tolerancias independientes.
    policy.overtime_grace_minutes = weekday_overtime_grace_minutes
    policy.weekday_overtime_grace_minutes = weekday_overtime_grace_minutes
    policy.saturday_overtime_grace_minutes = saturday_overtime_grace_minutes
    policy.updated_by = user.email
    policy.updated_at = datetime.utcnow()
    db.commit()
    return RedirectResponse("/data?policy_ok=Politica+de+marcadas+actualizada", status_code=303)


@web_router.post("/attendance/employees")
def create_employee(
    request: Request,
    employee_code: str = Form(..., min_length=1),
    full_name: str = Form(..., min_length=1),
    identification: Optional[str] = Form(None),
    area_id: str = Form(""),
    position_id: str = Form(""),
    branch_id: str = Form(""),
    db: Session = Depends(get_db),
):
    _browser_admin(request, db)
    db.add(
        HREmployee(
            employee_code=employee_code.strip(),
            full_name=full_name.strip(),
            identification=(identification or "").strip() or None,
            area_id=int(area_id) if area_id.strip() else None,
            position_id=int(position_id) if position_id.strip() else None,
            branch_id=int(branch_id) if branch_id.strip() else None,
        )
    )
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        return RedirectResponse("/attendance?error=Empleado+duplicado", status_code=303)
    return RedirectResponse("/attendance?ok=Empleado+creado", status_code=303)


@web_router.post("/attendance/device-users/{link_id}/employee")
def link_device_user(
    link_id: int,
    request: Request,
    employee_id: int = Form(...),
    db: Session = Depends(get_db),
):
    _browser_admin(request, db)
    link = db.query(AttendanceDeviceUser).filter(AttendanceDeviceUser.id == link_id).first()
    employee = db.query(HREmployee).filter(HREmployee.id == employee_id).first()
    if not link or not employee:
        raise HTTPException(status_code=404, detail="Registro no encontrado")
    link.employee_id = employee.id
    db.query(AttendancePunch).filter(
        AttendancePunch.device_id == link.device_id,
        AttendancePunch.device_user_id == link.device_user_id,
    ).update({"employee_id": employee.id}, synchronize_session=False)
    db.commit()
    return RedirectResponse("/attendance?ok=Usuario+vinculado", status_code=303)


@web_router.post("/attendance/sync-now")
def sync_attendance_now(request: Request, db: Session = Depends(get_db)):
    _browser_admin(request, db)
    device_code = os.getenv("ATTENDANCE_DEVICE_CODE", "ta040-central").strip()
    device_code = device_code.lower()
    pending = db.query(AttendanceSyncCommand).filter(
        AttendanceSyncCommand.device_code == device_code,
        AttendanceSyncCommand.status == "PENDING",
    ).first()
    if not pending:
        db.add(AttendanceSyncCommand(device_code=device_code))
        db.commit()
    device = db.query(AttendanceDevice).filter(AttendanceDevice.code == device_code).first()
    connector_online = bool(
        device and device.last_seen_at and device.last_seen_at >= datetime.utcnow() - timedelta(seconds=90)
    )
    if connector_online:
        message = quote_plus("Actualizacion solicitada. El agente local la procesara en pocos segundos.")
        return RedirectResponse(f"/attendance?ok={message}", status_code=303)
    message = quote_plus(
        "Solicitud guardada, pero el agente local esta offline. Se ejecutara cuando el servicio vuelva a conectarse."
    )
    return RedirectResponse(f"/attendance?error={message}", status_code=303)


@web_router.websocket("/ws/attendance")
async def attendance_websocket(websocket: WebSocket):
    token = websocket.cookies.get("access_token")
    db = get_session_local()()
    authorized = False
    try:
        if token:
            payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
            email = payload.get("sub")
            user = db.query(User).filter(User.email == email).first() if email else None
            authorized = bool(
                user
                and user.is_active
                and any(role.name == "administrador" for role in user.roles)
            )
    except JWTError:
        authorized = False
    finally:
        db.close()
    if not authorized:
        await websocket.close(code=4401)
        return

    # Start from the current point. New records are received immediately from the
    # local hub or recovered from PostgreSQL when another worker inserted them.
    last_punch_id = await asyncio.to_thread(_latest_punch_id)
    await websocket.accept()
    subscriber_id, queue = attendance_socket_hub.subscribe()
    try:
        await websocket.send_json({"type": "attendance.connected"})
        while True:
            try:
                message = await asyncio.wait_for(queue.get(), timeout=1)
                events = [
                    event for event in message.get("events", [])
                    if int(event.get("id") or 0) > last_punch_id
                ]
                if events:
                    last_punch_id = max(last_punch_id, max(int(event["id"]) for event in events))
                    await websocket.send_json({"type": "attendance.punches", "events": events})
            except asyncio.TimeoutError:
                events = await asyncio.to_thread(_socket_punch_events, last_punch_id)
                if events:
                    last_punch_id = max(int(event["id"]) for event in events)
                    await websocket.send_json({"type": "attendance.punches", "events": events})
    except Exception:
        pass
    finally:
        attendance_socket_hub.unsubscribe(subscriber_id)


@web_router.get("/attendance/live-punches")
def attendance_live_punches(request: Request, after_id: int = Query(0, ge=0), db: Session = Depends(get_db)):
    _browser_admin(request, db)
    punches = (
        db.query(AttendancePunch)
        .filter(AttendancePunch.id > after_id)
        .order_by(AttendancePunch.id.asc())
        .limit(100)
        .all()
    )
    return {
        "events": [
            {
                "id": punch.id,
                "occurred_at": punch.occurred_at.isoformat(timespec="seconds"),
                "date": punch.occurred_at.strftime("%d/%m/%Y"),
                "time": punch.occurred_at.strftime("%I:%M:%S %p"),
                "device_user_id": punch.device_user_id,
                "employee": punch.employee.full_name if punch.employee else "Sin vincular",
                "device": punch.device.name,
                "punch_state": punch.punch_state,
            }
            for punch in punches
        ]
    }


@web_router.get("/attendance/connector-status")
def attendance_connector_status(request: Request, db: Session = Depends(get_db)):
    _browser_admin(request, db)
    device = (
        db.query(AttendanceDevice)
        .filter(AttendanceDevice.active.is_(True))
        .order_by(AttendanceDevice.last_seen_at.desc())
        .first()
    )
    last_seen_at = device.last_seen_at if device else None
    # The local connector reports every two seconds. Keep the clock online during
    # short application restarts or reverse-proxy interruptions on the VPS.
    online = bool(last_seen_at and last_seen_at >= datetime.utcnow() - timedelta(seconds=90))
    return {
        "online": online,
        "device": device.name if device else None,
        "last_seen_at": last_seen_at.isoformat(timespec="seconds") if last_seen_at else None,
    }
