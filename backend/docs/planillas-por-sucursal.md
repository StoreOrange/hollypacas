# Planillas por sucursal

Aguinaldos (`/payroll/bonuses`) ofrece accesos visibles a cada sucursal autorizada. La selección separa empleados, borradores e historial; generar sigue creando únicamente un borrador revisable y el pago continúa siendo una operación explícita.

Liquidaciones (`/payroll/settlements`) usa una sucursal seleccionada para el cálculo, el selector de empleado y el historial. Por defecto se usa la sucursal del administrador si está autorizada, o la primera disponible. Una sucursal inexistente o fuera del alcance devuelve 403. El acceso a aguinaldos conserva la sucursal; crear, pagar o anular una liquidación conserva la selección al regresar. Se valida la autorización de sucursal también al anular y al pagar sin contabilidad integrada.

La liquidación final continúa siendo individual por empleado; consultar una sucursal no termina contratos ni registra pagos masivos.

Las fechas laborales se corrigen mediante el flujo auditado existente, que sincroniza ficha y perfil, recalcula borradores y registra las diferencias actuales de prestaciones sin reescribir planillas cerradas ni pagos.

Verificación: `python -m unittest tests.test_payroll_branch_selection tests.test_payroll_bonus_web tests.test_payroll_start_date tests.test_payroll_benefits` desde `backend`.
