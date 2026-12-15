# Comisiones: Global y Detalle

Dentro de Asignación de ventas se separan el resumen Global y el Detalle editable, sin sustituir los accesos a precios, reportes ni acciones de cierre. El resumen conserva todos los vendedores del período; pulsar un vendedor abre su detalle. El ancho del resumen depende del contenido y se desplaza dentro del contenedor en móvil.

El guardado sigue siendo automático, secuencial y con control de revisión/conflictos. Los cambios pendientes siguen guardándose al cambiar de vista. Se reutiliza el índice de filas por artículo, se agrupan actualizaciones visuales por frame y se espera 180 ms al escribir en la búsqueda para evitar reconstruir la grilla por tecla.

Abrir Asignación no calcula el segundo conjunto de reportes. Reportes se solicita al abrirlo y se reutiliza por hasta 30 segundos; un cambio guardado invalida esa vista. Una consulta nueva cancela la anterior y cada consulta tiene un límite de 20 segundos. Las consultas fallidas se pueden reintentar. Se conserva la normalización de asignaciones en el constructor principal y la validación de cantidades del servidor.

Validación: tests de comisiones normales/promoción y carga de reportes; Firefox offline con peticiones de guardado simuladas, reparto balanceado, cambio de pestaña durante guardado, tabla de ancho natural y carga única del reporte en escritorio/móvil.

## Precios de comisiones

La tercera pestaña integra la grilla de productos sin formularios anidados. Costo y venta son de consulta en USD; el costo almacenado en C$ se convierte con la última tasa vigente. Sin tasa válida se indica «Sin tasa». Los únicos importes editables son comisión normal y comisión de promoción. Se mantiene el significado de promoción vacía (pendiente) y cero (sin comisión).

La búsqueda y paginación muestran 25, 50 o 100 productos. Una consulta de lectura, limitada a 100 IDs, refresca la página visible al abrirla y cada 30 segundos mientras esté visible. No reemplaza entradas enfocadas o pendientes de guardar; un guardado invalida respuestas anteriores. Los cambios de tasas también actualizan el resumen y las asignaciones. Las URLs antiguas con `tab=precios` abren la pestaña integrada.
