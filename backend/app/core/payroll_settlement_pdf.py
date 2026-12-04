"""Simple settlement statement using saved totals and one consolidated debt balance."""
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


def build(row,company,generated,legacy_lines=(),movement=None,vacation_summary=None):
    company=company or {};output=io.BytesIO();name=company.get('trade_name') or 'PACAS HOLL'
    doc=SimpleDocTemplate(output,pagesize=letter,leftMargin=18*mm,rightMargin=18*mm,topMargin=14*mm,bottomMargin=15*mm,title=f'Liquidación LIQ-{row.id:06d}',author=name)
    ink=colors.HexColor('#202C3B');red=colors.HexColor('#A52833');gray=colors.HexColor('#667085');soft=colors.HexColor('#F5F6F8')
    body=ParagraphStyle('Body',fontName='Helvetica',fontSize=10,leading=13,textColor=ink)
    bold=ParagraphStyle('Bold',parent=body,fontName='Helvetica-Bold')
    small=ParagraphStyle('Small',parent=body,fontSize=8,leading=11,textColor=gray)
    title=ParagraphStyle('Title',parent=bold,fontSize=16,leading=20)
    section=ParagraphStyle('Section',parent=bold,textColor=red,spaceBefore=9,spaceAfter=5,keepWithNext=True)
    total_label=ParagraphStyle('TotalLabel',parent=bold,fontSize=11,leading=15)
    total_value=ParagraphStyle('TotalValue',parent=bold,fontSize=12,leading=16,alignment=2)
    right=ParagraphStyle('Right',parent=body,alignment=2)
    def p(value,style=body):return Paragraph(escape(str(value if value is not None else '-')).replace('\n','<br/>'),style)
    def cash(value):return f'C$ {Decimal(str(value or 0)):,.2f}'
    def dt(value):return value.strftime('%d/%m/%Y') if value else '-'
    def local(value):return value.replace(tzinfo=timezone.utc).astimezone(ZoneInfo('America/Managua')).strftime('%d/%m/%Y %H:%M') if value else '-'
    def table(rows,widths,padding=5):
        t=Table(rows,colWidths=widths,hAlign='LEFT');t.setStyle(TableStyle([('VALIGN',(0,0),(-1,-1),'TOP'),('LEFTPADDING',(0,0),(-1,-1),7),('RIGHTPADDING',(0,0),(-1,-1),7),('TOPPADDING',(0,0),(-1,-1),padding),('BOTTOMPADDING',(0,0),(-1,-1),padding),('ROWBACKGROUNDS',(0,0),(-1,-1),[colors.white,soft]),('LINEBELOW',(0,0),(-1,-1),.3,colors.HexColor('#E0E4EA'))]));return t
    identifier=f'LIQ-{row.id:06d}';state={'DRAFT':'BORRADOR - NO PAGADO','PAID':'PAGO REGISTRADO','VOID':'ANULADO - NO VÁLIDO PARA PAGO'}.get(row.status,row.status)
    story=[p(name,title),p('LIQUIDACIÓN FINAL DE EMPLEO',section),p(f'{identifier} | {row.branch.name} | {state}',small)]
    if company.get('ruc'):story.append(p('RUC: '+str(company['ruc']),small))
    if row.status=='PAID':story.append(p('Pago registrado el '+local(row.paid_at)+' - Nicaragua.',small))
    elif row.status=='DRAFT':story.append(p('Borrador para revisión. No acredita pago.',small))
    else:story.append(p('Documento anulado. El importe no autoriza pago.',small))
    start=row.termination_date-timedelta(days=row.service_days-1) if row.service_days>0 else None
    story += [p('Colaborador',section),table([
        [p(row.employee.full_name,bold),p(row.employee.employee_code)],
        [p('Identificación: '+(row.employee.identification or '________________')),p('Salario mensual: '+cash(row.salary_snapshot))],
        [p('Ingreso: '+dt(start)),p('Salida: '+dt(row.termination_date))],
        [p('Motivo: '+REASONS.get(row.reason_code,row.reason_code)),p('Servicio: '+str(row.service_days)+' días')],
    ],[doc.width*.58,doc.width*.42])]
    if vacation_summary:
        income=[('Vacaciones acumuladas del período completo',vacation_summary['gross'])]
        if vacation_summary['paid']:
            dates=vacation_summary['payment_dates']
            label='Menos: vacaciones pagadas'+(' '+dt(dates[0]) if len(dates)==1 else '')
            income.append((label,-Decimal(vacation_summary['paid'])))
        if vacation_summary['rest']:income.append(('Menos: vacaciones disfrutadas',-Decimal(vacation_summary['rest'])))
    else:income=[('Vacaciones pendientes registradas',row.vacation_amount)]
    income += [('Aguinaldo',row.bonus_amount),('Indemnización',row.seniority_amount)]
    if row.other_additions:income.append(('Otros ingresos'+(' - '+row.other_additions_detail if row.other_additions_detail else ''),row.other_additions))
    income.append(('Total prestaciones e ingresos',row.gross_amount))
    review=read(row)
    if review:
        applied=sum((Decimal(item['applied']) for item in review['debts']),Decimal(0))
        if Decimal(review['debt_total']):
            label='Abono a deuda consolidada (total '+cash(review['debt_total'])+')'
            if Decimal(review['remaining']):label+='\nSaldo de deuda pendiente: '+cash(review['remaining'])
            income.append((label,-applied))
        if Decimal(review['manual_applied']):income.append(('Deducción manual autorizada',-Decimal(review['manual_applied'])))
    elif row.deductions_amount:income.append(('Deuda y deducciones aplicadas',-Decimal(row.deductions_amount)))
    rows=[[p(label,bold if label=='Total prestaciones e ingresos' else body),p(cash(value),right)] for label,value in income]
    rows.append([p('TOTAL A PAGAR',total_label),p(cash(row.net_amount),total_value)])
    calculation=table(rows,[doc.width*.72,doc.width*.28],padding=6)
    calculation.setStyle(TableStyle([('LINEABOVE',(0,-1),(-1,-1),.8,ink),('BACKGROUND',(0,-1),(-1,-1),soft)]))
    story += [p('Cálculo de la liquidación',section),calculation]
    if row.status=='PAID' and movement:
        refs=[]
        if movement.accounting_entry_id:refs.append('Asiento #'+str(movement.accounting_entry_id))
        if movement.cash_receipt_id:refs.append('Recibo #'+str(movement.cash_receipt_id))
        if refs:story.append(p(' | '.join(refs),small))
    signatures=[Spacer(1,10*mm),table([[p('____________________________\nColaborador / '+('recibido' if row.status=='PAID' else 'revisión')),p('____________________________\nRepresentante del empleador')],[p('Fecha: ____________________'),p('Fecha: ____________________')]], [doc.width*.5,doc.width*.5])]
    story.append(KeepTogether(signatures))
    def footer(canvas,document):
        canvas.saveState();canvas.setFont('Helvetica',7);canvas.setFillColor(gray);canvas.drawString(doc.leftMargin,8*mm,identifier+' | '+state);canvas.drawRightString(doc.pagesize[0]-doc.rightMargin,8*mm,f'Página {document.page}');canvas.restoreState()
    doc.build(story,onFirstPage=footer,onLaterPages=footer)
    return output.getvalue()
