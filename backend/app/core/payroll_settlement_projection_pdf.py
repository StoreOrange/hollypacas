"""Individual illustrative settlement statement; no persisted settlement or payment."""
import io
from decimal import Decimal
from xml.sax.saxutils import escape
from reportlab.lib import colors
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.platypus import SimpleDocTemplate,Paragraph,Spacer,Table,TableStyle,KeepTogether
from .payroll_settlement_pdf import REASONS


def build(value,company,generated):
    if value.get('special_case')=='oded_two_periods_2026':
        from .payroll_settlement_dual_pdf import build as special_pdf
        return special_pdf(value,company,generated)
    employee=value['employee'];company=company or {};output=io.BytesIO()
    name=company.get('trade_name') or company.get('legal_name') or 'PACAS HOLL'
    identifier=f"SIM-{employee.id}-{value['end'].strftime('%Y%m%d')}"
    doc=SimpleDocTemplate(output,pagesize=letter,leftMargin=18*mm,rightMargin=18*mm,topMargin=15*mm,bottomMargin=17*mm,title='Borrador individual de liquidación - '+employee.full_name,author=name)
    ink=colors.HexColor('#263445');gray=colors.HexColor('#798494');red=colors.HexColor('#A13C47');soft=colors.HexColor('#F6F7F9');line=colors.HexColor('#E4E8EE')
    body=ParagraphStyle('Body',fontName='Helvetica',fontSize=9.5,leading=13,textColor=ink)
    bold=ParagraphStyle('Bold',parent=body,fontName='Helvetica-Bold')
    small=ParagraphStyle('Small',parent=body,fontSize=8,leading=11,textColor=gray)
    title=ParagraphStyle('Title',parent=bold,fontSize=17,leading=21)
    section=ParagraphStyle('Section',parent=bold,fontSize=10,textColor=red,spaceBefore=11,spaceAfter=6,keepWithNext=True)
    right=ParagraphStyle('Right',parent=body,alignment=2)
    total=ParagraphStyle('Total',parent=bold,fontSize=12,leading=16,alignment=2,textColor=red)
    def p(text,style=body):return Paragraph(escape(str(text if text is not None else '-')),style)
    def cash(amount):return 'C$ '+f'{Decimal(amount):,.2f}'
    def dt(day):return day.strftime('%d/%m/%Y') if day else '-'
    def units(days):return f'{Decimal(days):,.4f}'+' días'
    def table(rows,widths,head=False):
        result=Table(rows,colWidths=widths,hAlign='LEFT',repeatRows=1 if head else 0)
        result.setStyle(TableStyle([('VALIGN',(0,0),(-1,-1),'TOP'),('LEFTPADDING',(0,0),(-1,-1),8),('RIGHTPADDING',(0,0),(-1,-1),8),('TOPPADDING',(0,0),(-1,-1),7),('BOTTOMPADDING',(0,0),(-1,-1),7),('LINEBELOW',(0,0),(-1,-1),.4,line),('ROWBACKGROUNDS',(0,0),(-1,-1),[colors.white,soft])]))
        if head:result.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),soft)]))
        return result
    width=doc.width
    story=[p(name,title),p('LIQUIDACIÓN FINAL DE EMPLEO - BORRADOR',section),p(identifier+' | Ejemplar de revisión | '+(employee.branch.name if employee.branch else 'Sin sucursal'),small),Spacer(1,5*mm)]
    story.append(table([[p('COLABORADOR',small),p(employee.full_name,bold)],[p('Código / identificación',small),p((employee.employee_code or '-')+' / '+(employee.identification or '-'))],[p('Fecha de ingreso',small),p(dt(value['start']))],[p('Fecha de fin propuesta',small),p(dt(value['end']))],[p('Salario mensual',small),p(cash(value['salary']),bold)],[p('Tiempo de servicio',small),p(f"{value['years']} años, {value['months']} meses, {value['days']} días ({value['commercial_days']} días comerciales)")]], [width*.31,width*.69]))
    story += [p('Escenario: '+REASONS[value['reason']],small),p('Indemnización incluida: '+('Sí' if value['include_seniority'] else 'No'),small)]
    if value['saved_draft']:story.append(p('Existe el borrador registrado LIQ-'+str(value['saved_draft']).zfill(6)+'. Este ejemplar no lo modifica.',small))
    story.append(p('Prestaciones pendientes al corte',section))
    rows=[[p('Concepto',bold),p('Tiempo reconocido',bold),p('Importe C$',bold)]]
    for label,key in [('Vacaciones pendientes','vacation'),('Aguinaldo pendiente','bonus'),('Indemnización por antigüedad','seniority')]:rows.append([p(label),p(units(value[key+'_days']),small),p(cash(value[key+'_amount']),right)])
    story.append(table(rows,[width*.47,width*.27,width*.26],True))
    rows=[[p('Total de prestaciones',bold),p(cash(value['gross']),right)],[p('Menos: deuda aplicada'),p(cash(value['debt_applied']),right)],[p('TOTAL A PAGAR',bold),p(cash(value['payable']),total)]]
    result=table(rows,[width*.74,width*.26]);result.setStyle(TableStyle([('LINEABOVE',(0,-1),(-1,-1),.8,red),('BACKGROUND',(0,-1),(-1,-1),soft)]));story.append(KeepTogether([Spacer(1,3*mm),result]))
    if value['debt_total']:
        story.append(p('Deuda total registrada: '+cash(value['debt_total'])+' | Saldo de deuda después de la aplicación propuesta: '+cash(value['debt_remaining']),small))
    story += [p('Tiempos y valores de referencia',section),p('Mes comercial: 30 días. Año comercial: 360 días. Acumulación de vacaciones y aguinaldo: 2.5 días por mes; 2.5 / 30 por día comercial.',small),p('Salario por día: C$ '+f"{value['daily']:,.6f}"+' | Valor mensual de vacaciones / aguinaldo: '+cash(value['salary']/12)+' | Valor por día comercial: C$ '+f"{value['salary']/360:,.6f}",small)]
    references=[]
    for label,key in [('Vacaciones reconocidas hasta','vacation_paid_through'),('Aguinaldo reconocido hasta','bonus_paid_through'),('Antigüedad reconocida hasta','seniority_paid_through')]:
        if value[key]:references.append(label+' '+dt(value[key]))
    if references:story.append(p(' | '.join(references),small))
    story += [Spacer(1,4*mm),p('Borrador de consulta. No constituye recibo ni acredita pago. Se utilizan el salario, los pagos y las deudas registrados al momento de consultar. El aguinaldo conserva la protección aplicada por el sistema.',small)]
    def footer(canvas,document):
        canvas.saveState();canvas.setStrokeColor(line);canvas.line(doc.leftMargin,13*mm,letter[0]-doc.rightMargin,13*mm);canvas.setFillColor(gray);canvas.setFont('Helvetica',7);canvas.drawString(doc.leftMargin,9*mm,'BORRADOR - SIN PAGO NI ASIENTO CONTABLE | '+identifier);canvas.drawRightString(letter[0]-doc.rightMargin,9*mm,'Página '+str(document.page));canvas.restoreState()
    doc.build(story,onFirstPage=footer,onLaterPages=footer)
    return output.getvalue()
