# Aguinaldos de Pacas Holl

Módulo `/payroll/bonuses`, exclusivo de Hollpacas y administradores. Los accesos están junto a Liquidaciones y en Vacaciones y prestaciones. La entrada navideña dura 1.4 segundos y respeta movimiento reducido.

## Flujo

1. Consultar el año y sucursal. La consulta no contabiliza ni paga.
2. Revisar la fecha laboral vigente (`contract_start`, o `hire_date` si falta), la base salarial y la fecha `bonus_paid_through`. Una discrepancia de fechas se bloquea para que se corrija por el flujo auditado existente.
3. Generar una planilla en **borrador** con los empleados seleccionados. Guarda una fotografía por empleado y no mueve fondos. Puede anularse con motivo.
4. Revisar el PDF, que identifica explícitamente el borrador y añade el detalle de cálculo y espacio para firmas.
5. Registrar el pago de forma explícita: importe exacto, confirmación, diario de caja/banco y bodega de caja si se paga en efectivo. El pago, el asiento, el egreso y la fecha de cobertura se confirman juntos o se revierten juntos ante un error.
6. Emitir la planilla final y el consolidado anual de pagos. Las fotografías pagadas no se recalculan al consultar el reporte.

## Base laboral y salarial

- Ciclo anual: 1 de diciembre anterior a 30 de noviembre del año seleccionado.
- Base fija: salario mensual registrado en la última provisión disponible al corte; en su defecto la última planilla cerrada del mes de noviembre; si no existen esos registros, el perfil vigente, con aviso de verificación.
- Base variable: máximo de seis importes ordinarios revisados (junio–noviembre) y referencia obligatoria del sustento. Se sugieren salario base más adiciones de planillas cerradas, excluyendo horas extra, para revisión; las adiciones pueden requerir depuración y no se aprueban automáticamente como salario ordinario.
- Método documentado: días comerciales inclusivos 30/360; fin de mes normalizado al día 30, máximo 360 por ciclo. Importe = base mensual × días comerciales pendientes ÷ 360. Se muestran las fechas y la fórmula. Este cómputo comercial es la metodología del módulo; el texto legal establece la proporcionalidad, no una fórmula informática específica.
- No se descuentan préstamos, INSS, IR, vacaciones ni ausencias protegidas. El módulo no liquida automáticamente retenciones alimentarias judiciales ni indemnización por mora; requieren revisión específica. Señala pagos después del 10 de diciembre.
- Servicios de hasta un mes al corte se señalan para revisión de elegibilidad del art. 93. No se pagan automáticamente casos sin fecha, sin salario positivo en NIO, inactivos, ciclos anteriores sin cobertura registrada ni empleados con liquidación final en borrador.
- La generación es del año vigente y tras completar el corte. Los reportes históricos permanecen disponibles. Cada sucursal tiene su propia planilla; el consolidado anual reúne las pagadas dentro del alcance del administrador.

Fuente primaria revisada el 03/12/2026: [Código del Trabajo, Ley 185, artículos 93–97](https://www.mem.gob.ni/wp-content/uploads/2023/08/Ley-No.-185.pdf).

## Contabilidad y protección contra duplicados

Reutiliza `PayrollBenefitSetting` y `accounting_payroll`. No crea cuentas nuevas ni altera la configuración de prestaciones. El pasivo es `bonus_payable_id` (actualmente 21132, Aguinaldo por Pagar). El pago debita el pasivo y acredita la caja/banco; solo las diferencias entre el cálculo aprobado más la provisión del nuevo ciclo y el pasivo vigente ajustan `expense_id`. Se conserva el saldo de diciembre y solo se avanza `bonus_paid_through` al 30 de noviembre.

La operación utiliza el mismo bloqueo transaccional de prestaciones. Revalida datos laborales, base, cobertura, fotografía de importes, ausencia de otra planilla del año y liquidaciones pendientes antes de pagar. Repetir la confirmación de una planilla pagada no vuelve a pagar. Un borrador modificado queda bloqueado. No se ofrecen anulaciones automáticas de pagos ya contabilizados.

Nuevas tablas: `payroll_bonus_batches`, `payroll_bonus_lines`. No cambia columnas ni cálculos de salarios, vacaciones o indemnización existentes. Registrar el pago puede ajustar únicamente el componente de aguinaldo del acumulado vigente, con un asiento rastreable.

## Validación

Pruebas de cálculo, bloqueo de datos obsoletos, pago bancario, egreso de caja y reversión completa ante error. Prueba de confirmaciones simultáneas en un esquema PostgreSQL local desechable. Pruebas web de alcance, CSRF, revisión y confirmación de importes. Prueba de navegador con 17 empleados ficticios y contabilidad aislada, incluyendo borrador, PDF, pago, móvil y entrada navideña. No se generan pagos reales durante despliegue ni validación de producción.

## Participantes exclusivos de aguinaldo

`payroll_bonus_only_participants` habilita explícitamente a un colaborador para un año y una fecha de ingreso utilizada solo en aguinaldos. No activa la ficha ni el perfil ordinario, no cambia su fecha laboral general ni genera vacaciones o indemnización. La inclusión guarda responsable, motivo y fecha de registro. No habilita a empleados ya terminados ni elude la comprobación de pagos anteriores.

La interfaz y la generación de planillas colocan estos participantes después de los colaboradores ordinarios. La fecha de cálculo exclusiva queda congelada en el detalle de la planilla y en su evidencia. Al pagar, la contabilización utiliza Aguinaldo por Pagar y regulariza únicamente la provisión de aguinaldo disponible; no llama al devengo ordinario de vacaciones/antigüedad. La fecha de aguinaldo pagado hasta se actualiza para evitar un segundo pago, manteniendo inactivos los perfiles que ya lo estaban.

Las inclusiones en una planilla existente solo se realizan en borradores, con copia previa y revalidación de total/sucursal. Las planillas pagadas no se alteran. Pruebas: `tests.test_payroll_bonus_only`.

La participación exclusiva puede guardar `salary_base` para la base autorizada de aguinaldo del ciclo, sin cambiar el salario de la ficha ordinaria. La base exclusiva queda incluida en la evidencia y firma de validación; su cambio exige actualizar el borrador antes de pagarlo. No se modifica una planilla pagada.

## Selección inicial y planillas ya generadas

Los colaboradores elegibles aparecen seleccionados por defecto. Los incluidos en una planilla activa se muestran marcados y bloqueados, con su estado; no se vuelven a enviar como nuevas inclusiones. Cuando no quedan nuevos elegibles y existe un borrador, el formulario muestra **Ver planilla generada** y **Planilla PDF**, conservando el total ya generado en lugar de mostrar cero. La selección global refleja el estado de las casillas disponibles.

Una solicitud antigua sin empleados seleccionados reutiliza el borrador cuando sus colaboradores e importes siguen vigentes. Si está desactualizado, la actualización conserva el original como ANULADO y genera un nuevo BORRADOR auditado, excluyendo aguinaldos ya cubiertos e incorporando los nuevos colaboradores seleccionados. Sin borrador, una selección vacía explícita no se transforma en una inclusión no revisada. Se mantienen revisión, CSRF, alcance por sucursal y protección contra doble pago. Pruebas: `tests.test_payroll_bonus_web` y `tests/browser_bonus_roster.py` (Firefox móvil/desktop).

La actualización no modifica planillas pagadas, no registra pagos ni borra los detalles del borrador original. Mantiene la elección salarial y el sustento de los colaboradores que permanecen. Una persona inactiva sin evidencia de aguinaldo cubierto requiere revisión; no se la excluye silenciosamente. Los reintentos y formularios antiguos no generan duplicados ni reutilizan como resultado un borrador ya anulado.
