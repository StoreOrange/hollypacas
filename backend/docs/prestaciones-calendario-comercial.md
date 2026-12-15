# Prestaciones: calendario comercial 30/360

Vacaciones y aguinaldo acumulan 2.5 días por mes comercial: días comerciales × 2.5 / 30. La antigüedad usa días comerciales / 360, a 30 días anuales durante los primeros tres años y 20 a partir del cuarto, con tope de 150 días. No se redondea la tasa diaria; los importes finales se redondean a dos decimales.

El calendario inclusivo es el mismo que ya utilizaba el aguinaldo anual: día 31 y último día de febrero se normalizan a 30. El cálculo de antigüedad no se limita a 360 días de servicio; el aguinaldo anual conserva su límite por ciclo.

Las fechas originales y `service_days` calendario permanecen para reconstruir el período histórico; la estimación web muestra los días comerciales. Las liquidaciones pagadas o anuladas conservan sus importes. Los borradores se recalculan y deben validarse contra el saldo vigente antes de pagar. Se respeta `bonus_paid_through` y los pagos de vacaciones registrados.

Caso de control: Ariel, ingreso 08/09/2026, cese 15/12/2026, salario C$10,000, aguinaldo cubierto hasta 30/11: 98 días comerciales; vacaciones C$2,722.22, aguinaldo de 15 días comerciales C$416.67, antigüedad C$2,722.22, total sin descuentos/adiciones C$5,861.11.
