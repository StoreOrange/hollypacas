"""Printable branch-grouped summary; receives the same calculated rows as the web report."""
import io
from decimal import Decimal
from xml.sax.saxutils import escape
from reportlab.lib import colors
from reportlab.lib.pagesizes import landscape,letter
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.platypus import SimpleDocTemplate,Paragraph,Spacer,Table,TableStyle


def build(data,company,generated):
    company=company or {};out=io.BytesIO();page=landscape(letter)
    name=company.get('trade_name') or company.get('legal_name') or 'PACAS HOLL'
    doc=SimpleDocTemplate(out,pagesize=page,leftMargin=13*mm,rightMargin=13*mm,topMargin=12*mm,bottomMargin=14*mm,title='Resumen de liquidaciones al '+data['cutoff'].isoformat(),author=name)
    ink=colors.HexColor('#273545');gray=colors.HexColor('#7D8795');red=colors.HexColor('#A43F49');soft=colors.HexColor('#F6F7F9');line=colors.HexColor('#E3E7EC')
    body=ParagraphStyle('Body',fontName='Helvetica',fontSize=8,leading=10.5,textColor=ink)
    bold=ParagraphStyle('Bold',parent=body,fontName='Helvetica-Bold')
    small=ParagraphStyle('Small',parent=body,fontSize=7,leading=9,textColor=gray)
    heading=ParagraphStyle('Heading',parent=bold,fontSize=15,leading=19)
    caption=ParagraphStyle('Caption',parent=bold,fontSize=10,leading=14,textColor=red)
    right=ParagraphStyle('Right',parent=body,alignment=2)
    total=ParagraphStyle('Total',parent=bold,alignment=2,textColor=red)
    review=ParagraphStyle('Review',parent=small,textColor=red)
    def p(value,style=body):return Paragraph(escape(str(value if value is not None else '-')),style)
    def cash(value):return 'C$ '+format(Decimal(value),',.2f')
    def dt(value):return value.strftime('%d/%m/%Y')
    def cell(top,bottom=None,style=body):return [p(top,style)]+([p(bottom,small)] if bottom is not None else [])
    branch=next((b.name for b in data['branches'] if str(b.id)==str(data['branch_id'])), 'Todas las autorizadas')
    count=sum(len(g['rows']) for g in data['groups'])
    story=[p(name,heading),p('RESUMEN DE LIQUIDACIONES - BORRADOR',caption),
        p('Corte: '+dt(data['cutoff'])+' | Sucursal: '+branch+' | Empleados consultados: '+str(count),small),
        p('Escenario: '+data['reasons'][data['reason']]+' | Indemnización: '+('incluida' if data['seniority']=='1' else 'excluida'),small)]
    if generated:story.append(p('Generado: '+generated.strftime('%d/%m/%Y %H:%M')+' - Nicaragua',small))
    if data['review_count']:story.append(p(str(data['review_count'])+' empleados requieren revisión y no se incluyen en el total calculado.',review))
    if data.get('historical_special'):
        special=next(r['value'] for g in data['groups'] for r in g['rows'] if r['value'] and r['value'].get('special_case'))
        first,second=special['segments']
        story.append(p('Oded: primer tramo '+cash(first['salary'])+' con solo '+format(first['bonus_days'],'.1f')+' días de aguinaldo pendientes; segundo tramo '+cash(second['salary'])+' del '+dt(second['start'])+' al '+dt(second['end'])+'. Se aplica el escenario seleccionado.',small))
    story.append(p('Ejemplar de consulta. Base comercial: mes de 30 días y año de 360. Se utiliza la información registrada al consultar. No acredita pago ni genera asientos contables.',small))
    story.append(Spacer(1,4*mm))
    headers=['Colaborador','Ingreso / corte','Salario mensual','Tiempo de servicio','Vacaciones','Aguinaldo','Indemnización','Deuda aplicada','Total a pagar']
    rows=[[p(h,bold) for h in headers]];commands=[];valid_count=0
    for group in data['groups']:
        index=len(rows);rows.append([p(group['branch'].name,bold)]+['']*8)
        commands.extend([('SPAN',(0,index),(-1,index)),('BACKGROUND',(0,index),(-1,index),colors.HexColor('#F5EDF0'))])
        branch_total=Decimal(0)
        for row in group['rows']:
            employee=row['employee'];value=row['value'];index=len(rows)
            person=cell(employee.full_name,employee.employee_code,bold)
            if not value:
                rows.append([person,p('Requiere revisión: '+row['error'],review)]+['']*7)
                commands.append(('SPAN',(1,index),(-1,index)))
                continue
            valid_count+=1;branch_total+=value['payable']
            salary=cell(cash(value['salary']))
            if value.get('special_case'):
                person.append(p('Dos tramos; aguinaldo ajustado',small))
                salary=[p('Dos tramos',small)]+[p(cash(s['salary']),body) for s in value['segments']]
            debt=cell(cash(value['debt_applied']),'Total: '+cash(value['debt_total']),right)
            if value['debt_remaining']:debt.append(p('Pendiente: '+cash(value['debt_remaining']),small))
            rows.append([person,cell('Ingreso: '+dt(value['start']),'Corte: '+dt(value['end'])),salary,
                cell(str(value['years'])+' a '+str(value['months'])+' m '+str(value['days'])+' d',str(value['commercial_days'])+' días comerciales'),
                cell(cash(value['vacation_amount']),format(value['vacation_days'],',.4f')+' días',right),
                cell(cash(value['bonus_amount']),format(value['bonus_days'],',.4f')+' días',right),
                cell(cash(value['seniority_amount']),format(value['seniority_days'],',.4f')+' días de salario',right),debt,p(cash(value['payable']),total)])
        index=len(rows);rows.append([p('Subtotal '+group['branch'].name,bold)]+['']*7+[p(cash(branch_total),total)])
        commands.extend([('SPAN',(0,index),(7,index)),('BACKGROUND',(0,index),(-1,index),soft)])
    if not data['groups']:
        index=len(rows);rows.append([p('No hay empleados para los filtros seleccionados.',small)]+['']*8);commands.append(('SPAN',(0,index),(-1,index)))
    index=len(rows);rows.append([p('TOTAL A PAGAR - '+str(valid_count)+(' EMPLEADO CALCULADO' if valid_count==1 else ' EMPLEADOS CALCULADOS'),bold)]+['']*7+[p(cash(data['total']),total)])
    commands.extend([('SPAN',(0,index),(7,index)),('BACKGROUND',(0,index),(-1,index),colors.HexColor('#F5EDF0')),('LINEABOVE',(0,index),(-1,index),.8,red)])
    widths=[doc.width*f for f in [.18,.12,.105,.09,.105,.105,.105,.09,.10]]
    table=Table(rows,colWidths=widths,repeatRows=1,hAlign='LEFT')
    table.setStyle(TableStyle([('VALIGN',(0,0),(-1,-1),'TOP'),('LEFTPADDING',(0,0),(-1,-1),5),('RIGHTPADDING',(0,0),(-1,-1),5),('TOPPADDING',(0,0),(-1,-1),6),('BOTTOMPADDING',(0,0),(-1,-1),6),('LINEBELOW',(0,0),(-1,-1),.35,line),('BACKGROUND',(0,0),(-1,0),soft)]+commands))
    story.append(table)
    def footer(canvas,document):
        canvas.saveState();canvas.setFillColor(gray);canvas.setFont('Helvetica',7);canvas.drawString(doc.leftMargin,8*mm,'BORRADOR | Resumen de liquidaciones al '+dt(data['cutoff']));canvas.drawRightString(page[0]-doc.rightMargin,8*mm,'Página '+str(document.page));canvas.restoreState()
    doc.build(story,onFirstPage=footer,onLaterPages=footer)
    return out.getvalue()
