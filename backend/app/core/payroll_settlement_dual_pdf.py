"""Single-page illustrative statement for an explicitly authorized two-period case."""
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
    employee=value['employee'];company=company or {};out=io.BytesIO()
    company_name=company.get('trade_name') or company.get('legal_name') or 'PACAS HOLL'
    identifier=f"SIM-DOS-TRAMOS-{employee.id}-{value['end'].strftime('%Y%m%d')}"
    doc=SimpleDocTemplate(out,pagesize=letter,leftMargin=17*mm,rightMargin=17*mm,topMargin=14*mm,bottomMargin=16*mm,title='Liquidación de Oded - dos tramos',author=company_name)
    ink=colors.HexColor('#263445');red=colors.HexColor('#A13C47');gray=colors.HexColor('#7B8695');soft=colors.HexColor('#F6F7F9');line=colors.HexColor('#E4E8EE')
    body=ParagraphStyle('Body',fontName='Helvetica',fontSize=9,leading=12,textColor=ink)
    bold=ParagraphStyle('Bold',parent=body,fontName='Helvetica-Bold')
    small=ParagraphStyle('Small',parent=body,fontSize=8,leading=10.5,textColor=gray)
    title=ParagraphStyle('Title',parent=bold,fontSize=16,leading=20)
    section=ParagraphStyle('Section',parent=bold,textColor=red,fontSize=10,spaceBefore=10,spaceAfter=5,keepWithNext=True)
    right=ParagraphStyle('Right',parent=body,alignment=2)
    total=ParagraphStyle('Total',parent=bold,fontSize=12,leading=16,alignment=2,textColor=red)
    def p(text,style=body):return Paragraph(escape(str(text if text is not None else '-')),style)
    def cash(amount):return 'C$ '+format(Decimal(amount),',.2f')
    def day(d):return d.strftime('%d/%m/%Y')
    def table(rows,widths,header=False):
        t=Table(rows,colWidths=widths,hAlign='LEFT');t.setStyle(TableStyle([('VALIGN',(0,0),(-1,-1),'TOP'),('LEFTPADDING',(0,0),(-1,-1),8),('RIGHTPADDING',(0,0),(-1,-1),8),('TOPPADDING',(0,0),(-1,-1),6),('BOTTOMPADDING',(0,0),(-1,-1),6),('LINEBELOW',(0,0),(-1,-1),.35,line),('ROWBACKGROUNDS',(0,0),(-1,-1),[colors.white,soft])]))
        if header:t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),soft)]))
        return t
    w=doc.width
    story=[p(company_name,title),p('LIQUIDACIÓN FINAL DE EMPLEO - DOS TRAMOS',section),p('BORRADOR INDIVIDUAL | '+identifier,small),Spacer(1,4*mm),
        table([[p('COLABORADOR',small),p(employee.full_name,bold)],[p('Sucursal / código',small),p((employee.branch.name if employee.branch else '-')+' / '+(employee.employee_code or '-'))],[p('Corte final',small),p(day(value['end']))]], [w*.29,w*.71])]
    for index,segment in enumerate(value['segments'],1):
        story.append(p(f"LIQUIDACIÓN {index} | {day(segment['start'])} al {day(segment['end'])}",section))
        story.append(p('Salario mensual: '+cash(segment['salary'])+' | '+str(segment['commercial_days'])+' días comerciales | '+str(segment['commercial_days']//30)+' meses',bold))
        if segment.get('usd_reference'):story.append(p(segment['usd_reference']+' | Referencia informativa; base de cálculo '+cash(segment['salary'])+' al mes.',small))
        if segment.get('bonus_note'):story.append(p(segment['bonus_note'],small))
        rows=[[p('Concepto',bold),p('Tiempo reconocido',bold),p('Importe C$',bold)]]
        for label,key in [('Vacaciones','vacation'),('Aguinaldo','bonus'),('Indemnización por antigüedad','seniority')]:
            if key=='bonus':label='Aguinaldo pendiente' if segment.get('bonus_recognized_days') else 'Aguinaldo completo'
            rows.append([p(label),p(format(segment[key+'_days'],',.4f')+' días',small),p(cash(segment[key+'_amount']),right)])
        rows.append([p('Subtotal liquidación '+str(index),bold),p(''),p(cash(segment['gross']),right)])
        story.append(table(rows,[w*.49,w*.25,w*.26],True))
    rows=[]
    for index,segment in enumerate(value['segments'],1):rows.append([p('Liquidación '+str(index)+' - '+day(segment['start'])+' al '+day(segment['end'])),p(cash(segment['gross']),right)])
    for adjustment in value.get('adjustments',[]):rows.append([p(adjustment['label']),p(cash(-adjustment['amount']),right)])
    if value.get('debt_applied'):rows.append([p('Deuda aplicada una sola vez'),p(cash(-value['debt_applied']),right)])
    rows.append([p('TOTAL A PAGAR DE AMBAS LIQUIDACIONES',bold),p(cash(value['payable']),total)])
    consolidated=table(rows,[w*.73,w*.27]);consolidated.setStyle(TableStyle([('LINEABOVE',(0,-1),(-1,-1),.8,red),('BACKGROUND',(0,-1),(-1,-1),soft)]))
    story.append(KeepTogether([p('RESUMEN CONSOLIDADO',section),consolidated]))
    story += [Spacer(1,3*mm),p('Escenario: '+REASONS[value['reason']]+'. Indemnización incluida: '+('sí.' if value['include_seniority'] else 'no.'),small),p('Base comercial: mes de 30 días y año de 360 días. Vacaciones y aguinaldo: 2.5 días por mes. Cada componente se redondea a dos decimales antes de sumar.',small)]
    for note in value.get('notes',[]):story.append(p(note,small))
    story.append(p('Ejemplar de revisión. No acredita pago ni modifica el perfil salarial, la planilla o la contabilidad.',small))
    def footer(canvas,document):
        canvas.saveState();canvas.setFont('Helvetica',7);canvas.setFillColor(gray);canvas.drawString(doc.leftMargin,9*mm,'BORRADOR - SIN REGISTRO DE PAGO | '+identifier);canvas.drawRightString(letter[0]-doc.rightMargin,9*mm,'Página '+str(document.page));canvas.restoreState()
    doc.build(story,onFirstPage=footer,onLaterPages=footer)
    return out.getvalue()
