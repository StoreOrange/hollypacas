# Liquidaciones con deuda excedente

La generación revisa el saldo total de cada deuda activa cuya fecha de inicio no sea posterior al cese, restando las aplicaciones en planillas cerradas y liquidaciones pagadas mediante `_debt_paid`. No depende del interruptor de descuento periódico ni se limita a una cuota. Las deudas se aplican por fecha e identificador.

El borrador conserva en `debt_review_json` el detalle de saldo original, importe aplicable, pendiente, deducción manual solicitada/aplicable y saldo de referencia. Este último puede ser negativo. El neto efectivo se calcula por separado: las deducciones ordinarias se limitan a las prestaciones distintas del aguinaldo. El exceso registrado sigue adeudado; una deducción manual excedente se muestra sin aplicar, pero no crea un préstamo nuevo. El artículo 97 protege el décimo tercer mes; no se consumen estos importes con deudas ordinarias.

Generar o recalcular un borrador no aplica abonos reales, no cierra al empleado ni mueve caja. Los borradores anteriores pueden actualizarse con **Recalcular y actualizar deudas**, que también refresca salario y prestaciones conservando motivo, fecha de cese, adiciones y decisión de indemnización. Solo un pago confirmado contabiliza el importe aplicable a las deudas. Un cambio posterior en las deudas exige revisar de nuevo el borrador.

En efectivo, la caja se selecciona automáticamente solo cuando existe una única bodega activa en la sucursal. Si hay varias, el usuario debe escoger. El nombre mostrado es `Bodega.name`. Transferencia/cheque no requieren bodega. Un neto cero se contabiliza como compensación sin diario de pago ni egreso de caja; no se crea dinero negativo. Se mantienen los controles de sucursal, periodo contable abierto, caja abierta y consistencia de vacaciones/salario.

Migración: columna nullable `payroll_settlements.debt_review_json TEXT`, añadida de forma idempotente en `init_db`. Los registros históricos permanecen intactos. Los flujos de corrección de fecha laboral y pagos de vacaciones reajustan el presupuesto aplicable de los nuevos borradores revisados.

Pruebas: `python -m unittest tests.test_payroll_settlement_debts tests.test_payroll_branch_selection tests.test_payroll_bonus_web tests.test_payroll_bonus tests.test_payroll_start_date tests.test_payroll_benefits tests.test_payroll_debt_reports`.

Fuente: https://www.poderjudicial.gob.ni/carrerajudicial/pdf/codigo_trabajo_nicaragua.pdf
