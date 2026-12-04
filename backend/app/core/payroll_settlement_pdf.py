"""Formal settlement statement: stored amounts, explicit payment state, no writes."""
import io
from datetime import timedelta,timezone
from decimal import Decimal
from zoneinfo import ZoneInfo
from xml.sax.saxutils import escape
from reportlab.lib import colors
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.platypus import SimpleDocTemplate,Paragraph,Spacer,Table,TableStyle,KeepTogether
from .payroll_settlement_debts import read

REASONS={'DISMISSAL_UNJUSTIFIED':'Despido sin causa justificada','DISMISSAL_JUSTIFIED':'Despido con causa justificada','RESIGNATION':'Renuncia','MUTUAL_AGREEMENT':'Mutuo acuerdo','CONTRACT_END':'Finalización de contrato','OTHER':'Otro motivo'}


def build(row,company,generated,legacy_lines=(),movement=None):
    output=io.BytesIO();company=company or {}
    name=company.get('trade_name') or 'PACAS HOLL'
    doc=SimpleDocTemplate(output,pagesize=letter,leftMargin=18*mm,rightMargin=18*mm,topMargin=16*mm,bottomMargin=18*mm,title=f'Liquidación final LIQ-{row.id:06d}',author=name)
    ink=colors.HexColor('#202C3B');red=colors.HexColor('#A52833');gray=colors.HexColor('#667085');soft=colors.HexColor('#F6F7F9')
    body=ParagraphStyle('SettlementBody',fontName='Helvetica',fontSize=9,leading=13,textColor=ink,spaceAfter=3)
    small=ParagraphStyle('SettlementSmall',parent=body,fontSize=8,leading=11,textColor=gray)
    title=ParagraphStyle('SettlementTitle',parent=body,fontName='Helvetica-Bold',fontSize=18,leading=22,spaceAfter=5)
    section=ParagraphStyle('SettlementSection',parent=body,fontName='Helvetica-Bold',fontSize=10,leading=14,textColor=red,spaceBefore=10,spaceAfter=6,keepWithNext=True)
    bold=ParagraphStyle('SettlementBold',parent=body,fontName='Helvetica-Bold')
    head=ParagraphStyle('SettlementHead',parent=body,fontName='Helvetica-Bold',fontSize=8,leading=11,textColor=colors.white)
    def p(text,style=body):return Paragraph(escape(str(text if text is not None else '-')).replace('\n','<br/>'),style)
    def cash(value):return f'C$ {Decimal(str(value or 0)):,.2f}'
    def dt(value):return value.strftime('%d/%m/%Y') if value else '-'
    def local(value):return value.replace(tzinfo=timezone.utc).astimezone(ZoneInfo('America/Managua')).strftime('%d/%m/%Y %H:%M') if value else '-'
    def table(rows,widths,header=False):
        result=Table(rows,colWidths=widths,repeatRows=1 if header else 0,hAlign='LEFT')
        rules=[('VALIGN',(0,0),(-1,-1),'TOP'),('LEFTPADDING',(0,0),(-1,-1),7),('RIGHTPADDING',(0,0),(-1,-1),7),('TOPPADDING',(0,0),(-1,-1),6),('BOTTOMPADDING',(0,0),(-1,-1),6),('LINEBELOW',(0,0),(-1,-1),.35,colors.HexColor('#E0E4EA'))]
        if header:rules += [('BACKGROUND',(0,0),(-1,0),ink)]
        else:rules += [('ROWBACKGROUNDS',(0,0),(-1,-1),[colors.white,soft])]
        result.setStyle(TableStyle(rules));return result
    state={'DRAFT':'BORRADOR - NO PAGADO','PAID':'PAGO REGISTRADO','VOID':'ANULADO - SIN VALIDEZ PARA PAGO'}.get(row.status,row.status)
    identifier=f'LIQ-{row.id:06d}'
    story=[p(name,title)]
    if company.get('legal_name'):story.append(p(company['legal_name'],small))
    if company.get('ruc'):story.append(p('RUC: '+str(company['ruc']),small))
    story += [p('DOCUMENTO DE LIQUIDACIÓN FINAL DE EMPLEO',section),p(identifier+' | '+state,bold),p(f'Sucursal: {row.branch.name} | Emitido: {generated:%d/%m/%Y %H:%M} - Nicaragua',small)]
    if row.status=='DRAFT':story.append(p('Propuesta para revisión. Este documento no acredita pago, recibido ni terminación registrada en el sistema.',small))
    if row.status=='VOID':story.append(p('Motivo de anulación: '+(row.void_reason or '-'),small))
    start=row.termination_date-timedelta(days=row.service_days-1) if row.service_days>0 else None
    story += [p('1. Datos del colaborador y terminación',section),table([
        [p('Colaborador\n'+row.employee.full_name,bold),p('Código\n'+row.employee.employee_code)],
        [p('Identificación\n'+(row.employee.identification or '________________________')),p('Salario mensual de cálculo\n'+cash(row.salary_snapshot))],
        [p('Ingreso utilizado\n'+dt(start)),p('Fecha efectiva de terminación\n'+dt(row.termination_date))],
        [p('Tiempo de servicio\n'+str(row.service_days)+' días'),p('Motivo\n'+REASONS.get(row.reason_code,row.reason_code))],
        [p('Detalle del motivo\n'+row.reason_detail),p('Indemnización incluida\n'+('Sí' if row.apply_seniority else 'No'))]
    ],[doc.width*.57,doc.width*.43])]
    income=[['Concepto','Detalle / base','Importe C$'],['Vacaciones pendientes',f'{row.vacation_days:,.4f} días',cash(row.vacation_amount)],['Aguinaldo pendiente',f'{row.bonus_days:,.4f} días equivalentes',cash(row.bonus_amount)],['Indemnización por antigüedad',f'{row.seniority_days:,.4f} días aprobados',cash(row.seniority_amount)],['Otros ingresos especiales',row.other_additions_detail or ('Sin concepto en registro anterior' if row.other_additions else 'No aplica'),cash(row.other_additions)],['TOTAL PRESTACIONES E INGRESOS','',cash(row.gross_amount)]]
    story += [p('2. Prestaciones e ingresos',section),table([[p(x,head if i==0 else bold if i==len(income)-1 else body) for x in line] for i,line in enumerate(income)],[doc.width*.41,doc.width*.35,doc.width*.24],True)]
    review=read(row)
    debt_rows=[[p(x,head) for x in ['Deuda / concepto','Saldo revisado','Aplicado','Pendiente']]]
    if review:
        for item in review['debts']:
            debt_rows.append([p(f"#{item['id']} - {item['type']}\n{item['description']}"),p(cash(item['pending'])),p(cash(item['applied'])),p(cash(item['remaining']))])
    else:
        for item in legacy_lines:
            debt_rows.append([p(f'#{item.employee_deduction_id} - '+item.employee_deduction.description),p('No registrado'),p(cash(item.amount)),p('No registrado')])
    if len(debt_rows)==1:debt_rows.append([p('Sin deudas incluidas en este documento'),p('-'),p(cash(0)),p('-')])
    story += [p('3. Deudas y deducciones',section),table(debt_rows,[doc.width*.43,doc.width*.19,doc.width*.19,doc.width*.19],True)]
    if not review:story.append(p('Registro anterior: los saldos históricos de deuda no fueron guardados; se muestran únicamente las aplicaciones registradas, sin reconstruir saldos con datos actuales.',small))
    if not review:
        manual=Decimal(row.deductions_amount)-sum((Decimal(line.amount) for line in legacy_lines),Decimal(0))
        if manual>0:story.append(p('Deducción manual registrada: '+cash(manual),small))
    if review and Decimal(review['manual_requested']):story.append(p('Deducción manual solicitada: '+cash(review['manual_requested'])+' | Aplicada: '+cash(review['manual_applied'])+' | Sin aplicar: '+cash(review['manual_unapplied']),small))
    totals=[[p('Deducciones aplicadas'),p(cash(row.deductions_amount),bold)],[p('NETO A PAGAR' if row.status!='PAID' else 'NETO DEL PAGO REGISTRADO',bold),p(cash(row.net_amount),bold)]]
    if review:totals += [[p('Saldo de referencia: ingresos menos deuda total revisada'),p(cash(review['reference_net']))],[p('Deuda restante después de la aplicación '+('registrada' if row.status=='PAID' else 'propuesta')),p(cash(review['remaining']))]]
    story += [KeepTogether([Spacer(1,4*mm),table(totals,[doc.width*.73,doc.width*.27]),p('El saldo de referencia puede ser negativo. No equivale a una salida de caja negativa. La deuda restante no se considera cancelada; el aguinaldo se mantiene separado de descuentos ordinarios.',small)])]
    if row.status=='PAID':
        receipt=f' | Recibo de caja #{movement.cash_receipt_id}' if movement and movement.cash_receipt_id else ''
        entry=f' | Asiento contable #{movement.accounting_entry_id}' if movement and movement.accounting_entry_id else ''
        story += [p('4. Registro del pago',section),p('Fecha/hora: '+local(row.paid_at)+' - Nicaragua | Responsable: '+str(row.paid_by or '-')+entry+receipt,small)]
    signature=[p('Firmas y constancia',section),p('La firma en un borrador corresponde a revisión y no acredita recepción de dinero. En un documento pagado, la constancia se limita al importe efectivamente recibido; no implica cancelación de saldos pendientes ni renuncia general de derechos.',small),Spacer(1,12*mm),table([[p('____________________________\nColaborador - firma / recibido'),p('____________________________\nRepresentante del empleador')],[p('Identificación: __________________'),p('Nombre / cargo: _________________')],[p('Fecha: ________________________'),p('Fecha: ________________________')]], [doc.width*.5,doc.width*.5])]
    story += [KeepTogether(signature)]
    def footer(canvas,document):
        canvas.saveState();canvas.setStrokeColor(red);canvas.line(doc.leftMargin,13*mm,doc.pagesize[0]-doc.rightMargin,13*mm);canvas.setFont('Helvetica',7);canvas.setFillColor(gray);canvas.drawString(doc.leftMargin,9*mm,identifier+' | '+state);canvas.drawRightString(doc.pagesize[0]-doc.rightMargin,9*mm,f'Página {document.page}');canvas.restoreState()
    def continuation(canvas,document):
        footer(canvas,document)
        canvas.saveState();canvas.setFont('Helvetica',7);canvas.setFillColor(gray);canvas.drawString(doc.leftMargin,doc.pagesize[1]-10*mm,name+' | LIQUIDACIÓN FINAL | '+identifier);canvas.restoreState()
    doc.build(story,onFirstPage=footer,onLaterPages=continuation)
    return output.getvalue()
