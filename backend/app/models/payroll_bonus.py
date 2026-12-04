"""Annual thirteenth-month payroll; immutable snapshots after generation."""
from datetime import datetime
from sqlalchemy import Column,Integer,String,Date,DateTime,Numeric,Text,ForeignKey,UniqueConstraint
from sqlalchemy.orm import relationship
from ..database import Base

class PayrollBonusBatch(Base):
    __tablename__='payroll_bonus_batches'
    id=Column(Integer,primary_key=True)
    operation_key=Column(String(32),nullable=False,unique=True)
    year=Column(Integer,nullable=False)
    branch_id=Column(Integer,ForeignKey('branches.id'),nullable=False)
    cycle_start=Column(Date,nullable=False)
    cycle_end=Column(Date,nullable=False)
    status=Column(String(16),nullable=False,default='DRAFT')
    total_amount=Column(Numeric(14,2),nullable=False)
    created_by=Column(String(160),nullable=False)
    created_at=Column(DateTime,nullable=False,default=datetime.utcnow)
    paid_by=Column(String(160))
    paid_at=Column(DateTime)
    payment_date=Column(Date)
    payment_method=Column(String(20))
    journal_id=Column(Integer,ForeignKey('accounting_journals.id'))
    accounting_entry_id=Column(Integer,ForeignKey('accounting_entries.id'))
    cash_receipt_id=Column(Integer,ForeignKey('recibos_caja.id'))
    void_reason=Column(String(400))
    voided_by=Column(String(160))
    voided_at=Column(DateTime)
    branch=relationship('Branch')
    lines=relationship('PayrollBonusLine',back_populates='batch',cascade='all, delete-orphan',order_by='PayrollBonusLine.id')

class PayrollBonusLine(Base):
    __tablename__='payroll_bonus_lines'
    id=Column(Integer,primary_key=True)
    batch_id=Column(Integer,ForeignKey('payroll_bonus_batches.id'),nullable=False,index=True)
    employee_id=Column(Integer,ForeignKey('hr_employees.id'),nullable=False,index=True)
    employee_name=Column(String(160),nullable=False)
    employee_code=Column(String(40),nullable=False)
    hire_date=Column(Date,nullable=False)
    earned_from=Column(Date,nullable=False)
    earned_to=Column(Date,nullable=False)
    commercial_days=Column(Integer,nullable=False)
    salary_basis=Column(String(16),nullable=False)
    salary=Column(Numeric(14,2),nullable=False)
    amount=Column(Numeric(14,2),nullable=False)
    evidence_json=Column(Text,nullable=False)
    fingerprint=Column(String(64),nullable=False)
    batch=relationship('PayrollBonusBatch',back_populates='lines')
    employee=relationship('HREmployee')


class PayrollBonusOnlyParticipant(Base):
    """Explicit annual eligibility without activating ordinary payroll or benefits."""
    __tablename__='payroll_bonus_only_participants'
    __table_args__=(UniqueConstraint('year','employee_id',name='uq_bonus_only_employee_year'),)
    id=Column(Integer,primary_key=True)
    year=Column(Integer,nullable=False)
    employee_id=Column(Integer,ForeignKey('hr_employees.id'),nullable=False)
    hire_date=Column(Date,nullable=False)
    salary_base=Column(Numeric(14,2),nullable=True)
    reason=Column(String(400),nullable=False)
    created_by=Column(String(160),nullable=False)
    created_at=Column(DateTime,nullable=False,default=datetime.utcnow)
