# Resumen y ejemplares de liquidación

Liquidaciones incluye dos accesos: **Resumen por empleado** y **Borrador individual PDF**. Ambos abren `/payroll/settlements/summary`, con filtros de sucursal autorizada, empleado, corte y escenario. Se puede incluir o excluir indemnización; el supuesto se muestra expresamente en el documento. La fecha de fin es una propuesta, no una terminación laboral registrada.

El resumen agrupa empleados vigentes por sucursal y muestra ingreso, fin propuesto, salario mensual, tiempo comercial, días e importes de vacaciones, aguinaldo e indemnización, deuda total, deuda aplicable y total a pagar. El saldo de deuda no aplicable permanece separado. Las filas con perfiles incompletos o fechas inconsistentes indican revisión y no se suman como si fueran cero. Los empleados liquidados/inactivos de perfil no se recalculan como una segunda liquidación pagable.

El cálculo llama a `_benefit_preview`, al saldo de vacaciones y al cálculo de deudas que usa la liquidación operativa. No cambia calendarios, reglas ni acumulados. Respeta los días ya reconocidos en el perfil y las vacaciones registradas. El corte determina el tiempo devengado; salarios, pagos y deudas son los registrados al consultar (no una reconstrucción histórica de versiones anteriores de la base).

`/payroll/settlements/projection/{employee_id}.pdf` vuelve a verificar autorización de sucursal y recalcula el mismo escenario. El ejemplar se marca BORRADOR, lleva referencia SIM y detalla tiempos, dinero, deuda y neto propuesto. No crea filas de `PayrollSettlement`, no asigna deudas a una liquidación, no paga ni modifica caja/bancos, vacaciones o asientos. No tiene botones de pago.

Las rutas son GET y las respuestas llevan `Cache-Control: no-store`. No hay migración de datos. El PDF se construye en memoria con ReportLab; la inspección visual de QA usa PyMuPDF disponible localmente, sin añadir dependencia al servidor.

Pruebas: consistencia con el cálculo operativo, mes/año comercial, pagos reconocidos, deuda superior a prestaciones, protección del aguinaldo, fecha futura solo de consulta, revisión de datos inválidos, permisos por sucursal, salida PDF inline de una página y ausencia de efectos contables. El PDF de prueba se conserva en `tmp/pdfs/proyeccion-liquidacion-qa.pdf` como artefacto de QA, no como liquidación real.

## Caso exclusivo de Oded al 31/12/2026

Identidad comprobada en producción: empleado 1, código EMP-00001, Oded Alfonso Garcia Ortiz. Solo para esa identidad, en Hollpacas y con corte exacto 31/12/2026, se sustituye la proyección ordinaria por dos períodos autorizados: 01/03–30/09/2026 con C$17,000 mensuales y 01/10–31/12/2026 con C$37,000 mensuales. La referencia US$500 quincenal no se convierte ni se suma como ingreso adicional. El perfil ordinario inactivo y su sueldo no se modifican.

Cada período utiliza el calendario y el motor de prestaciones existentes. Aclaración posterior del usuario: en el tramo C$17,000 ya se aplicó aguinaldo y únicamente queda un mes (2.5 días, C$1,416.67); sus vacaciones e indemnización permanecen completas (17.5 días, C$9,916.67 cada una). El reconocimiento de seis meses de aguinaldo corresponde al borrador específico, no a la creación o reasignación de pagos contables. Subtotal: C$21,250.01.

En el tramo del 01/10 al 31/12/2026 a C$37,000, las tres prestaciones quedan completas: 90 días comerciales y 7.5 días de cada prestación, por C$9,250.00 cada una. Subtotal: C$27,750.00. Total consolidado con indemnización: C$49,000.01. El tiempo de servicio conjunto es de 300 días comerciales (10 meses). No se vuelve a descontar el pago global de aguinaldo ni se aplica al segundo tramo. El PDF muestra los dos cuadros y un único total en una hoja, y el resumen web coincide.

El pago de aguinaldo registrado el 15/12/2026 se conserva sin cambios. Este ajuste de proyección no altera perfil, nómina, pagos, movimientos ni asientos. Otros trabajadores, empresas, fechas y liquidaciones operativas conservan su cálculo ordinario. Si aparecen movimientos de vacaciones, deudas o liquidaciones ya pagadas dentro del período, se exige conciliación antes de generar el ejemplar especial.

## Imprimir resumen PDF

El botón **Imprimir resumen PDF**, junto a «Generar informe web», envía los filtros actuales mediante GET a `/payroll/settlements/summary.pdf` y abre otra pestaña. Se conservan sucursal, empleado, fecha de corte, motivo y opción de indemnización. La fecha utiliza el control nativo para evitar que el selector global recupere una fecha anterior al perder foco.

Web y PDF comparten `report_data`; no existe una segunda fórmula de liquidación. El PDF horizontal incluye fechas, salario o bases por tramo, tiempo comercial, tiempos e importes de prestaciones, deuda aplicada/total, subtotales de sucursal y total general. Las filas que requieren revisión se identifican y no se suman como importes válidos. Los encabezados se repiten en cada página. El archivo se abre inline, con `Cache-Control: no-store`, y mantiene la autenticación administrativa y el alcance de sucursal de la pantalla. No registra pagos ni liquidaciones.

Validado: filtros en Firefox móvil y escritorio, apertura en otra pestaña, errores y permisos de sucursal, coincidencia de totales, paginación de 30 empleados, salida PDF legible y ausencia de movimientos contables.
