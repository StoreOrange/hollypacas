# Renovación de contratos después de liquidación

La liquidación pagada termina y desactiva el contrato por diseño. Una renovación requiere un registro explícito en `payroll_contract_renewals`, asociado a la liquidación pagada y al nuevo inicio. Conserva el salario, las liquidaciones, sus aplicaciones de deudas y la fecha original de contratación. El nuevo inicio se registra en el perfil salarial.

La planilla consulta la fecha del contrato vigente al corte: diciembre conserva el contrato anterior aunque enero ya esté preparado. Los beneficios del nuevo contrato empiezan desde su nuevo inicio; no se vuelven a descontar préstamos pagados en liquidación. Una liquidación anterior solo deja de bloquear el contrato nuevo cuando existe esta renovación explícita; se siguen bloqueando borradores y liquidaciones del contrato vigente.

Operación revisada de Central: `PYTHONPATH=. venv/bin/python scripts/renew_holl_contracts_20270101.py` valida diez contratos y simula la planilla del 16–31/12/2026 sin confirmar cambios. Añadir `--apply` guarda un respaldo privado, registra renovaciones desde el 01/01/2027 y actualiza exclusivamente la planilla en borrador. No paga ni cierra la planilla. No repetir el lote: tiene validaciones contra duplicados.

Por instrucción expresa del usuario se elimina la deuda futura sin pagos #15 de Gricelda, con respaldo; se conserva #17 de Edwin por C$2,466 con inicio 31/01/2027. No se reactivan empleados despedidos en fechas anteriores ni se modifica Estelí.

Validación: pruebas de salario y ausencias antes/después, límites contractuales y beneficios de enero, exclusión de doble cobro, conservación de deudas futuras, validación de fechas y duplicados; regresiones de liquidaciones y reportes.
