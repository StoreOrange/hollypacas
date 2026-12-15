import unittest
from datetime import date
from decimal import Decimal as D
from types import SimpleNamespace as N
from app.core.payroll_calendar import commercial_days
from app.core.payroll_benefits import month_days,seniority_entitlement,money
from app.core.payroll_bonus import commercial_days as annual_days
from app.routers.payroll import _benefit_preview

class CommercialCalendarTests(unittest.TestCase):
    def test_ariel_paid_annual_plus_new_cycle(self):
        start,end=date(2026,9,8),date(2026,12,15)
        self.assertEqual(commercial_days(start,end),98)
        self.assertEqual(annual_days(start,date(2026,11,30)),83)
        self.assertEqual(commercial_days(date(2026,12,1),end),15)
        employee=N(hire_date=start)
        profile=N(contract_start=start,monthly_salary=D(10000),vacation_paid_through=None,bonus_paid_through=date(2026,11,30),seniority_paid_through=None)
        values=_benefit_preview(profile,employee,end)
        self.assertEqual(values['service_days'],99) # Actual audit dates remain reconstructible.
        self.assertEqual(values['vacation_amount'],D('2722.22'))
        self.assertEqual(values['bonus_amount'],D('416.67'))
        self.assertEqual(values['seniority_amount'],D('2722.22'))
        self.assertEqual(sum(values[k] for k in ['vacation_amount','bonus_amount','seniority_amount']),D('5861.11'))
    def test_half_month_same_rate_in_30_and_31_day_months(self):
        for month in (1,4,7,12):
            self.assertEqual(month_days(date(2026,month,1),date(2026,month,15)),D('1.25'))
    def test_long_service_not_capped_to_annual_bonus(self):
        self.assertEqual(commercial_days(date(2022,12,5),date(2026,12,4)),1440)
        self.assertEqual(annual_days(date(2022,12,5),date(2026,12,4)),360)
        self.assertEqual(seniority_entitlement(date(2022,12,5),date(2026,12,4)),110)
        self.assertEqual(seniority_entitlement(date(2000,1,1),date(2026,12,15)),150)
    def test_no_daily_rounding(self):
        self.assertEqual(month_days(date(2026,12,1),date(2026,12,15)),D(15)*D('2.5')/30)
        self.assertEqual(money(D(10000)/30*month_days(date(2026,12,1),date(2026,12,15))),D('416.67'))
    def test_empty_period(self):
        self.assertEqual(commercial_days(None,date(2026,1,1)),0)
        self.assertEqual(commercial_days(date(2026,2,1),date(2026,1,1)),0)
