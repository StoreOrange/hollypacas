"""Read-only debt reports reuse the payroll's confirmed application/balance rules."""
from decimal import Decimal, ROUND_HALF_UP

ZERO = Decimal('0.00')


def money(value):
    return Decimal(str(value or 0)).quantize(Decimal('.01'), rounding=ROUND_HALF_UP)


def build(rows, branch_scope=None):
    scope = set(branch_scope or [])
    employees = {}
    pending, settled, branches = [], [], {}
    for row in rows:
        debt = row['item']
        employee = debt.employee
        if scope and employee.branch_id not in scope:
            continue
        branch = employee.branch
        branch_name = branch.name if branch else 'Sin sucursal'
        branch_id = employee.branch_id or 0
        branches[branch_id] = branch_name
        original, applied = money(debt.original_amount), money(row['paid'])
        balance = max(ZERO, original-applied)
        entry = dict(id=debt.id, employee_id=employee.id, employee=employee.full_name,
            employee_code=employee.employee_code, branch_id=branch_id, branch=branch_name,
            type=debt.deduction_type.name if debt.deduction_type else 'Sin tipo',
            description=debt.description, start=debt.start_date, original=original,
            applied=applied, balance=balance, balance_cents=int(balance*100),
            original_cents=int(original*100), applied_cents=int(applied*100),
            installments=row['paid_installments'], status=row['display_status'])
        if balance:
            pending.append(entry)
            summary=employees.setdefault(employee.id,dict(employee_id=employee.id,employee=employee.full_name,
                employee_code=employee.employee_code,branch_id=branch_id,branch=branch_name,count=0,balance=ZERO,balance_cents=0))
            summary['count']+=1;summary['balance']+=balance;summary['balance_cents']+=int(balance*100)
        else:
            entry['status']='CANCELADA / SALDADA'
            settled.append(entry)
    order=lambda row:(row['employee'].casefold(),str(row.get('start') or ''),row['id'])
    return dict(summary=sorted(employees.values(),key=lambda row:row['employee'].casefold()),
        pending=sorted(pending,key=order),settled=sorted(settled,key=order),
        branches=sorted(branches.items(),key=lambda pair:pair[1].casefold()),
        pending_total=sum((row['balance'] for row in pending),ZERO),
        settled_total=sum((row['applied'] for row in settled),ZERO))
