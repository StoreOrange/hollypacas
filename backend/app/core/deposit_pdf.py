"""Wrapped deposit observations for both PDF report formats."""
from xml.sax.saxutils import escape
from reportlab.lib import colors
from reportlab.lib.styles import ParagraphStyle
from reportlab.platypus import Paragraph


def observation(deposit,width,font_size=9):
    value=' '.join(str(getattr(deposit,'observacion','') or '').split())
    if not value:return None,0
    style=ParagraphStyle('DepositObservation',fontName='Times-Roman',fontSize=font_size,leading=font_size+2,textColor=colors.HexColor('#475569'))
    paragraph=Paragraph('<b>Observación:</b> '+escape(value),style)
    _,height=paragraph.wrap(width,10000)
    return paragraph,height


def draw_observation(canvas,paragraph,x,top,height):
    if paragraph:
        canvas.saveState();paragraph.drawOn(canvas,x,top-height);canvas.restoreState()
