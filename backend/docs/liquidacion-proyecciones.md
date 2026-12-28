# Resumen y ejemplares de liquidación

Liquidaciones incluye dos accesos: **Resumen por empleado** y **Borrador individual PDF**. Ambos abren `/payroll/settlements/summary`, con filtros de sucursal autorizada, empleado, corte y escenario. Se puede incluir o excluir indemnización; el supuesto se muestra expresamente en el documento. La fecha de fin es una propuesta, no una terminación laboral registrada.

El resumen agrupa empleados vigentes por sucursal y muestra ingreso, fin propuesto, salario mensual, tiempo comercial, días e importes de vacaciones, aguinaldo e indemnización, deuda total, deuda aplicable y total a pagar. El saldo de deuda no aplicable permanece separado. Las filas con perfiles incompletos o fechas inconsistentes indican revisión y no se suman como si fueran cero. Los empleados liquidados/inactivos de perfil no se recalculan como una segunda liquidación pagable.

El cálculo llama a `_benefit_preview`, al saldo de vacaciones y al cálculo de deudas que usa la liquidación operativa. No cambia calendarios, reglas ni acumulados. Respeta los días ya reconocidos en el perfil y las vacaciones registradas. El corte determina el tiempo devengado; salarios, pagos y deudas son los registrados al consultar (no una reconstrucción histórica de versiones anteriores de la base).

`/payroll/settlements/projection/{employee_id}.pdf` vuelve a verificar autorización de sucursal y recalcula el mismo escenario. El ejemplar se marca BORRADOR, lleva referencia SIM y detalla tiempos, dinero, deuda y neto propuesto. No crea filas de `PayrollSettlement`, no asigna deudas a una liquidación, no paga ni modifica caja/bancos, vacaciones o asientos. No tiene botones de pago.

Las rutas son GET y las respuestas llevan `Cache-Control: no-store`. No hay migración de datos. El PDF se construye en memoria con ReportLab; la inspección visual de QA usa PyMuPDF disponible localmente, sin añadir dependencia al servidor.

Pruebas: consistencia con el cálculo operativo, mes/año comercial, pagos reconocidos, deuda superior a prestaciones, protección del aguinaldo, fecha futura solo de consulta, revisión de datos inválidos, permisos por sucursal, salida PDF inline de una página y ausencia de efectos contables. El PDF de prueba se conserva en `tmp/pdfs/proyeccion-liquidacion-qa.pdf` como artefacto de QA, no como liquidación real.
