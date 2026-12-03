"""Printable annual-bonus payroll and employee calculation annex; frozen batch data only."""
import io,json
from xml.sax.saxutils import escape
from reportlab.lib import colors
from reportlab.lib.pagesizes import landscape,letter
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.platypus import SimpleDocTemplate,Paragraph,Spacer,Table,TableStyle,PageBreak,KeepTogether
from .payroll_bonus import LAW_URL


def build(batches,company,generated,consolidated=False):
    stream=io.BytesIO();doc=SimpleDocTemplate(stream,pagesize=landscape(letter),leftMargin=13*mm,rightMargin=13*mm,topMargin=14*mm,bottomMargin=16*mm,title='Planilla de aguinaldo',author=company.get('trade_name') or 'Pacas Holl')
    ink=colors.HexColor('#173C35');soft=colors.HexColor('#F1F6F3');muted=colors.HexColor('#73847B')
    body=ParagraphStyle('BonusBody',fontName='Helvetica',fontSize=8,leading=11,textColor=ink)
    small=ParagraphStyle('BonusSmall',parent=body,fontSize=7,leading=10,textColor=muted)
    head=ParagraphStyle('BonusHead',parent=body,fontName='Helvetica-Bold',textColor=colors.white,fontSize=7,leading=10)
    title=ParagraphStyle('BonusTitle',parent=body,fontName='Helvetica-Bold',fontSize=19,leading=24,spaceAfter=8)
    section=ParagraphStyle('BonusSection',parent=body,fontName='Helvetica-Bold',fontSize=11,leading=15,spaceBefore=10,spaceAfter=7)
    def p(value,style=body):return Paragraph(escape(str(value if value is not None else '-')).replace('\n','<br/>'),style)
    def money(value):return f'{value:,.2f}'
    def dt(value):return value.strftime('%d/%m/%Y') if value else '-'
    def table(rows,widths,headers=True):
        t=Table(rows,colWidths=widths,repeatRows=1 if headers else 0,hAlign='LEFT')
        rules=[('VALIGN',(0,0),(-1,-1),'TOP'),('LEFTPADDING',(0,0),(-1,-1),6),('RIGHTPADDING',(0,0),(-1,-1),6),('TOPPADDING',(0,0),(-1,-1),7),('BOTTOMPADDING',(0,0),(-1,-1),7),('LINEBELOW',(0,0),(-1,-1),.35,colors.HexColor('#DFE9E2'))]
        if headers:rules.extend([('BACKGROUND',(0,0),(-1,0),ink),('ROWBACKGROUNDS',(0,1),(-1,-1),[colors.white,soft])])
        t.setStyle(TableStyle(rules));return t
    year=batches[0].year
    story=[p(company.get('trade_name') or 'PACAS HOLL',title),p('PLANILLA DE AGUINALDO · DÉCIMO TERCER MES',section),p(f'Año {year} | Generado {generated:%d/%m/%Y %H:%M} · Nicaragua',small)]
    if company.get('legal_name'):story.append(p(company['legal_name'],small))
    if company.get('ruc'):story.append(p('RUC: '+str(company['ruc']),small))
    if consolidated:story.append(p('CONSOLIDADO DE PAGOS REGISTRADOS · solo planillas pagadas',section))
    total=0
    for batch in batches:
        state={'DRAFT':'BORRADOR · NO PAGADO','PAID':'PAGADO','VOID':'ANULADO · NO PAGADO'}.get(batch.status,batch.status)
        story += [Spacer(1,4*mm),p(f'AG-{batch.year}-{batch.id:05d} · {batch.branch.name} · {state}',section),p(f'Ciclo: {dt(batch.cycle_start)} al {dt(batch.cycle_end)} | Responsable: {batch.created_by}',small)]
        if batch.status=='PAID':story.append(p(f'Pago: {dt(batch.payment_date)} | {batch.payment_method} | Asiento #{batch.accounting_entry_id}'+(f' | Recibo de caja #{batch.cash_receipt_id}' if batch.cash_receipt_id else ''),small))
        if batch.status=='VOID':story.append(p('Motivo de anulación: '+(batch.void_reason or '-'),small))
        rows=[[p(x,head) for x in ['Empleado / código','Ingreso vigente','Desde / hasta','Días 30/360','Base salarial C$','Aguinaldo C$','Deducción C$','Neto C$','Firma / recibido']]]
        for line in batch.lines:
            rows.append([p(line.employee_name+'\n'+line.employee_code),p(dt(line.hire_date)),p(dt(line.earned_from)+'\n'+dt(line.earned_to)),p(line.commercial_days),p(money(line.salary)),p(money(line.amount)),p('0.00'),p(money(line.amount)),p('________________')])
        rows.append([p('TOTAL',section),p(''),p(''),p(''),p(''),p(money(batch.total_amount)),p('0.00'),p(money(batch.total_amount)),p('')])
        factors=[.22,.085,.115,.065,.10,.10,.075,.10,.14];scale=sum(factors)
        story.append(table(rows,[doc.width*x/scale for x in factors]))
        total+=batch.total_amount
    if consolidated:story += [Spacer(1,4*mm),p(f'TOTAL GENERAL PAGADO C$ {money(total)}',section)]
    story += [Spacer(1,7*mm),p('Elaborado por: ____________________     Revisado por: ____________________     Autorizado por: ____________________',body),Spacer(1,4*mm),p('Cálculo: salario mensual ordinario × días comerciales pendientes ÷ 360. Cada mes se normaliza a 30 días, fin de mes a día 30, con máximo de un salario por ciclo. Las fechas laborales y salariales corresponden a la revisión al generar esta planilla.',small),p('Artículos 93–97, Ley 185. Salario fijo: último salario mensual ordinario al corte; salario variable: mayor importe ordinario mensual de los seis meses revisados. Sin IR, INSS ni descuentos ordinarios. Las retenciones alimentarias judiciales requieren revisión específica y no se aplican automáticamente en este módulo.',small),p('Fuente legal: '+LAW_URL,small)]
    # An annex makes the underlying basis auditable without widening the signature sheet.
    story.append(PageBreak());story.append(p('ANEXO · DETALLE DE CÁLCULO',title))
    for batch in batches:
        for line in batch.lines:
            evidence=json.loads(line.evidence_json)
            cells=[[p(line.employee_name,section),p(f'AG-{batch.year}-{batch.id:05d} · {batch.branch.name}',small)],
                   [p('Ingreso vigente: '+dt(line.hire_date)),p(f'Tiempo reconocido: {dt(line.earned_from)} al {dt(line.earned_to)}')],
                   [p('Base: '+('Salario fijo' if line.salary_basis=='FIXED' else 'Salario variable · máximo de 6 meses')),p(f'C$ {money(line.salary)} × {line.commercial_days} ÷ 360 = C$ {money(line.amount)}')],
                   [p('Sustento: '+evidence.get('source',''),small),p('Referencia: '+(evidence.get('reference') or 'Perfil y registros salariales del sistema'),small)]]
            if evidence.get('months'):cells.append([p('Salarios ordinarios revisados',small),p(' | '.join(f"{row['month']}: C$ {money(float(row['amount']))}" for row in evidence['months']),small)])
            story += [KeepTogether([table(cells,[doc.width*.48,doc.width*.52],False),Spacer(1,5*mm)])]
    def footer(canvas,document):
        canvas.saveState();canvas.setFont('Helvetica',7);canvas.setFillColor(muted);canvas.drawString(doc.leftMargin,9*mm,'PACAS HOLL · Aguinaldo · Mantener junto al comprobante contable');canvas.drawRightString(doc.pagesize[0]-doc.rightMargin,9*mm,f'Página {document.page}');canvas.restoreState()
    doc.build(story,onFirstPage=footer,onLaterPages=footer);return stream.getvalue()
