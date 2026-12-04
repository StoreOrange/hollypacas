# Liquidaciones con deuda excedente

La generación revisa el saldo total de cada deuda activa cuya fecha de inicio no sea posterior al cese, restando las aplicaciones en planillas cerradas y liquidaciones pagadas mediante `_debt_paid`. No depende del interruptor de descuento periódico ni se limita a una cuota. Las deudas se aplican por fecha e identificador.

El borrador conserva en `debt_review_json` el detalle de saldo original, importe aplicable, pendiente, deducción manual solicitada/aplicable y saldo de referencia. Este último puede ser negativo. El neto efectivo se calcula por separado: las deducciones ordinarias se limitan a las prestaciones distintas del aguinaldo. El exceso registrado sigue adeudado; una deducción manual excedente se muestra sin aplicar, pero no crea un préstamo nuevo. El artículo 97 protege el décimo tercer mes; no se consumen estos importes con deudas ordinarias.

Generar o recalcular un borrador no aplica abonos reales, no cierra al empleado ni mueve caja. Los borradores anteriores pueden actualizarse con **Recalcular y actualizar deudas**, que también refresca salario y prestaciones conservando motivo, fecha de cese, adiciones y decisión de indemnización. Solo un pago confirmado contabiliza el importe aplicable a las deudas. Un cambio posterior en las deudas exige revisar de nuevo el borrador.

En efectivo, la caja se selecciona automáticamente solo cuando existe una única bodega activa en la sucursal. Si hay varias, el usuario debe escoger. El nombre mostrado es `Bodega.name`. Transferencia/cheque no requieren bodega. Un neto cero se contabiliza como compensación sin diario de pago ni egreso de caja; no se crea dinero negativo. Se mantienen los controles de sucursal, periodo contable abierto, caja abierta y consistencia de vacaciones/salario.

Migración: columna nullable `payroll_settlements.debt_review_json TEXT`, añadida de forma idempotente en `init_db`. Los registros históricos permanecen intactos. Los flujos de corrección de fecha laboral y pagos de vacaciones reajustan el presupuesto aplicable de los nuevos borradores revisados.

Pruebas: `python -m unittest tests.test_payroll_settlement_debts tests.test_payroll_branch_selection tests.test_payroll_bonus_web tests.test_payroll_bonus tests.test_payroll_start_date tests.test_payroll_benefits tests.test_payroll_debt_reports`.

Fuente: https://www.poderjudicial.gob.ni/carrerajudicial/pdf/codigo_trabajo_nicaragua.pdf

## Revisión integral del 4 de diciembre de 2026

- Las deudas pausadas mantienen saldo pendiente: también se revisan al liquidar, aunque no estén cobrando cuotas ordinarias.
- Los ingresos especiales admiten importe y concepto, tanto al crear como al recalcular un borrador. Se valida importe finito no negativo con dos decimales, concepto obligatorio cuando hay ingreso y máximo de 300 caracteres. La nueva columna nullable `other_additions_detail` conserva el historial anterior sin modificarlo.
- Se comprueba perfil laboral vigente, moneda NIO, salario positivo, fechas consistentes y motivo de salida válido. Un empleado inactivo con perfil aún vigente puede liquidarse; un empleado ya liquidado no se vuelve a pagar.
- Antes de pagar se revisan nuevamente las prestaciones, incluido aguinaldo y antigüedad, y las sumas de bruto, descuentos y neto. Un cambio posterior exige recalcular el borrador.
- La antigüedad se calcula con aniversarios completos y fracción del año real, evitando que un año bisiesto agregue antigüedad. Los periodos de antigüedad ya pagados se restan conservando el tramo original de servicio. La escala conserva 30 días por cada uno de los primeros tres años y 20 posteriores, máximo 150; el mínimo de indemnización aplicable se revisa por separado en la liquidación según la opción aprobada.
- La selección de despido justificado desmarca inicialmente la indemnización del art. 45 en la interfaz; la decisión final sigue siendo revisada por el administrador. No se certifica automáticamente la justificación jurídica de un despido.
- Las fechas pagadas hasta nunca retroceden al cerrar. Los reportes de planilla mantienen los cálculos históricos y saldos del colaborador aunque pase a estado terminado.
- La anulación toma el mismo bloqueo de transacción que el pago para impedir una anulación concurrente después de pagar. Se prueba en un esquema PostgreSQL local aislado, que se elimina al terminar.

Validación: 91 pruebas de liquidaciones, deudas, prestaciones, fechas, sucursales y aguinaldos; prueba concurrente PostgreSQL pagar/anular. La auditoría de producción es de solo lectura; no selecciona colaboradores ni registra pagos o terminaciones reales. La validación cubre el salario fijo registrado y los campos actuales del sistema; convenios especiales, salarios variables e indemnizaciones judiciales necesitan su sustento específico.

## Documento formal imprimible

Cada registro del historial muestra **Imprimir liquidación PDF** debajo del nombre del colaborador. Abre `/payroll/settlements/{id}/report.pdf` en una pestaña nueva, con acceso de administrador y validación de sucursal. Imprimir no paga, recalcula, termina contratos ni crea asientos.

El documento tamaño carta incluye empresa/RUC, colaborador, identificación, fechas utilizadas, motivo, salario y días de cálculo, prestaciones, ingresos especiales con concepto, deuda/aplicación/pendiente, deducción manual, neto y firmas. Las cifras se toman de los importes guardados; el ingreso usado se reconstruye desde la fecha de cese y los días de servicio guardados. Los saldos históricos de deudas provienen de la revisión congelada. Para registros anteriores sin revisión, se identifican los saldos no registrados y se muestran únicamente las aplicaciones guardadas, sin sustituirlos por saldos actuales.

BORRADOR, PAGO REGISTRADO y ANULADO aparecen explícitos en encabezado y pie. Solo un documento con pago registrado muestra los datos de pago y referencias contables/caja disponibles. No se presenta un borrador como recibo ni se incluyen cláusulas de renuncia general. Los totales se mantienen juntos y cada página conserva el identificador de la liquidación.

Pruebas: `python -m unittest tests.test_payroll_settlement_pdf tests.test_payroll_settlement_debts tests.test_payroll_branch_selection`. Revisión visual de un PDF de prueba de dos páginas; apertura inline, controles de sucursal y ausencia de movimientos de dinero.

## Formato simple

La pantalla y el PDF muestran un único total de deuda anterior a la liquidación, el descuento aplicado y la deuda restante. Se elimina del documento el listado por préstamo y el saldo de referencia, que continúan disponibles en los datos internos de auditoría. **TOTAL A PAGAR** usa el neto guardado, se muestra al inicio del PDF en una banda destacada y en el resumen de la pantalla. Los ingresos, descuento y firmas se presentan de forma compacta; el documento habitual ocupa una hoja. Los estados borrador/pagado/anulado se conservan. El cambio es de presentación y no recalcula ni modifica importes financieros.

## Vacaciones pagadas previamente y total al final

El documento presenta el cálculo del período completo, resta los pagos de vacaciones registrados y coloca un único **TOTAL A PAGAR** al final, en tamaño moderado. La deuda se resume en una sola línea de cálculo que identifica el total consolidado, el importe efectivamente aplicado y, cuando existe, el remanente. Se elimina el bloque de deuda repetido y el encabezado de total grande.

`payroll_settlement_vacation_summary` reconstruye el ingreso utilizado desde los días de servicio y la fecha de salida guardados, calcula vacaciones del período y toma movimientos CASH/REST activos hasta el cese. Excluye SETTLEMENT para no descontar la propia liquidación; no usa la fecha global pagada hasta posterior al cierre como inicio del período. Solo presenta ese desglose cuando concilia exactamente con el saldo registrado. Si el historial no concilia, conserva el pendiente guardado, sin fabricar ajustes. No se modifican pagos anteriores ni se vuelve a descontar el pago previo del saldo neto.
