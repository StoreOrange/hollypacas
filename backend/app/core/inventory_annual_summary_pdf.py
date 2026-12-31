"""One concise A4 page appended to the existing inventory PDF."""
from xml.sax.saxutils import escape
from reportlab.lib import colors
from reportlab.lib.styles import ParagraphStyle
from reportlab.platypus import Paragraph, Table, TableStyle, Spacer, Frame


def draw(canvas, data, width, height, branch_label, generated):
    margin=34;available=width-2*margin
    title=ParagraphStyle('annual-title',fontName='Helvetica-Bold',fontSize=16,leading=20,textColor=colors.HexColor('#991b1b'))
    body=ParagraphStyle('annual-body',fontName='Helvetica',fontSize=9,leading=12)
    small=ParagraphStyle('annual-small',parent=body,fontSize=8,leading=10)
    section=ParagraphStyle('annual-section',parent=body,fontName='Helvetica-Bold',fontSize=10,leading=14,spaceBefore=9,spaceAfter=4)
    def p(text,style=body):return Paragraph(str(text),style)
    def cash(value):return 'C$ '+format(value,',.2f')
    story=[p('ROTACIÓN DE INVENTARIO · 2026',title),p(escape(branch_label)+' · 01/01/2026 al 31/12/2026',body),
        p('Registros al '+generated.strftime('%d/%m/%Y %H:%M')+' · Saldos actuales del inventario.',small),Spacer(1,10)]
    cards=Table([[p('<b>Códigos con venta</b><br/>'+str(data['sold_count'])+' de '+str(data['evaluated'])+' ('+format(data['sold_pct'],'.1f')+'%)'),
                  p('<b>Códigos con saldo sin venta neta</b><br/>'+str(data['no_sales']))],
                 [p('<b>Ventas netas 2026</b><br/>'+cash(data['revenue'])),
                  p('<b>Capital con baja salida</b><br/>'+cash(data['risk_cost'])+' ('+format(data['risk_pct'],'.1f')+'%)')]],colWidths=[available/2]*2)
    cards.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,-1),colors.HexColor('#f8fafc')),('VALIGN',(0,0),(-1,-1),'TOP'),('BOX',(0,0),(-1,-1),.5,colors.HexColor('#e2e8f0')),('TOPPADDING',(0,0),(-1,-1),7),('BOTTOMPADDING',(0,0),(-1,-1),7)]));story.append(cards)
    for label,key,last_header in [('Inventario a revisar · '+str(data['risk_count'])+' códigos','risks','Motivo'),('Más vendidos · por venta neta','best_sellers','Venta neta'),('Mayor aporte de utilidad estimada','best_gains','Utilidad / margen')]:
        story.append(p(label,section))
        rows=[[p('<b>Producto</b>',small),p('<b>Saldo</b>',small),p('<b>Vendidas</b>',small),p('<b>'+last_header+'</b>',small)]]
        for row in data[key]:
            name=row['name'] if len(row['name'])<=67 else row['name'][:64]+'...'
            detail=escape(row['reason']) if key=='risks' else cash(row['revenue']) if key=='best_sellers' else cash(row['profit'])+' / '+format(row['margin'],'.1f')+'%'
            rows.append([p('<b>'+escape(row['code'])+'</b> · '+escape(name),small),p(format(row['stock'],',.2f'),small),p(format(row['sold'],',.2f'),small),p(detail,small)])
        if len(rows)==1:rows.append([p('Sin productos para este grupo.',small),'','',''])
        table=Table(rows,colWidths=[available*.46,available*.12,available*.13,available*.29])
        table.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#e2e8f0')),('VALIGN',(0,0),(-1,-1),'TOP'),('LINEBELOW',(0,0),(-1,-1),.3,colors.HexColor('#e2e8f0')),('TOPPADDING',(0,0),(-1,-1),5),('BOTTOMPADDING',(0,0),(-1,-1),5)]));story.append(table)
    story += [p('Acción sugerida',section),p('Priorizar la salida del stock inmovilizado; reponer los más vendidos según saldo y mantener los productos con mayor aporte de utilidad.',small),Spacer(1,7),
        p('<b>Criterio:</b> baja salida = saldo positivo sin venta neta y antigüedad de ingreso de 90 días o desconocida, o última venta hace 90 días. Sin venta 2026: '+str(data['no_sales'])+' códigos con saldo.',small),
        p('<b>Base:</b> códigos evaluados con saldo o actividad; ventas no anuladas, descuentos y devoluciones registrados. Traslados no son ventas. Cantidades en la unidad original de cada producto. Utilidad bruta estimada con costo actual de ficha; verificar costos y unidades. No es ganancia contable histórica. Porcentaje de capital sobre stock positivo a ese costo.',small),
        p('Control de datos: '+str(data['missing_cost'])+' códigos sin costo positivo; '+str(data['negative_stock'])+' con saldo negativo. Se conservan los saldos registrados.',small)]
    frame=Frame(margin,margin,available,height-2*margin,leftPadding=0,rightPadding=0,topPadding=0,bottomPadding=0)
    frame.addFromList(story,canvas)
    if story:raise ValueError('El resumen anual excede su página de impresión')
    canvas.showPage()
