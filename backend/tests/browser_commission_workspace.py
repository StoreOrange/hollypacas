"""Offline Firefox: tabs, compact summary, autosave and on-demand reports."""
from pathlib import Path
from urllib.parse import urlsplit
import json,re
from app.models.inventory import ExchangeRate,Producto
from playwright.sync_api import sync_playwright
from tests.test_commission_workspace import CommissionWorkspaceTests
case=CommissionWorkspaceTests();case.setUp()
try:
 product=case.case.db.get(Producto,1);product.costo_producto=3700;product.precio_venta1_usd=150
 case.case.db.add(ExchangeRate(effective_date=case.case.day,period='QA',rate=37));case.case.db.commit()
 html=case.render().body.decode()
finally:case.tearDown()
root=Path('app/static')
html=html.replace('<head>','<head><meta charset="utf-8"><link rel="stylesheet" href="/static/vendor/bootstrap.min.css"><style>body{margin:0;font-family:Arial}main{min-width:0;max-width:100%}.d-none,[hidden]{display:none!important}</style>')
with sync_playwright() as p:
 browser=p.firefox.launch()
 for width in [1920,390]:
  page=browser.new_page(viewport={'width':width,'height':1000});errors=[];saves=[];reports=[];price_saves=[];price_reads=[]
  price_state={"id":1,"costo_usd":100,"precio_venta_usd":150,"comision":10,"comision_promocion":2}
  page.on('pageerror',lambda e:errors.append(str(e)))
  def handle(route):
   req=route.request;path=urlsplit(req.url).path
   if path=='/workspace':return route.fulfill(body=html,content_type='text/html')
   if path.startswith('/static/'):
    file=root/path.removeprefix('/static/')
    return route.fulfill(path=str(file)) if file.is_file() else route.abort()
   if path=='/sales/comisiones/asignaciones/autoguardar':
    data=req.post_data_json;saves.append(data)
    assert sum(int(r['cantidad']) for r in data['rows'])==3
    return route.fulfill(json={'ok':True,'revision':'qa-saved','comision_unit_usd':10,'rows':[dict(r,temp_id=r['temp_id'] or 999) for r in data['rows']]})
   if path=='/sales/comisiones/precios/estado':
    price_reads.append(req.url)
    return route.fulfill(json={'ok':True,'rate':37,'rows':[dict(price_state)]})
   if path=='/sales/comisiones/precios':
    raw=req.post_data;price_saves.append(raw)
    assert 'costo_producto' not in raw and 'precio_venta1_usd' not in raw
    for name,key in [('comision_1','comision'),('comision_promocion_1','comision_promocion')]:
     price_state[key]=float(re.search('name="'+name+'"\\r\\n\\r\\n([^\\r]+)',raw).group(1))
    return route.fulfill(json={'ok':True,'rates':{'1':{'comision_usd':price_state['comision'],'comision_promocion_usd':price_state['comision_promocion']}}})
   if path=='/sales/comisiones/reportes/vista':
    reports.append(req.url)
    return route.fulfill(body='<div id="tab-reportes"><p>Reporte de prueba guardado</p><form><input name="rep_start_date" value="2026-09-30"></form></div>',content_type='text/html')
   route.abort()
  page.route('**/*',handle);page.goto('http://qa.local/workspace');page.wait_for_function("document.querySelector('#assign-vendor-summary-body').children.length > 0")
  assert page.locator('#commission-global').is_visible() and not page.locator('#commission-workbench').is_visible()
  summary=page.locator('.commission-summary-wrap table').bounding_box();wrap=page.locator('.commission-summary-wrap').bounding_box()
  if width==1920:assert summary['width']<1000,summary
  else:assert wrap['width']<=width,wrap
  assert len(reports)==0
  page.screenshot(path=f'../tmp/commissions-global-{width}.png',full_page=True)
  page.locator('#assign-vendor-summary-body [data-show-vendor="1"]').click()
  assert page.locator('#commission-workbench').is_visible() and not page.locator('#commission-global').is_visible()
  page.locator('[data-toggle-vendor="1"]').click() if page.locator('[data-toggle-vendor="1"]').get_attribute('aria-expanded')!='true' else None
  row=page.locator('[data-assignment-row][data-venta-item-id="1"]').first
  row.locator('.assignment-split').click()
  clone=page.locator('[data-assignment-row][data-venta-item-id="1"][data-is-primary="0"]').first
  clone.locator('.assignment-vendedor').select_option('2')
  page.locator('#commission-vendor-view').select_option('2')
  clone.locator('.assignment-qty').fill('0');clone.locator('.assignment-qty').fill('1')
  page.locator('#commission-global-tab').click()
  page.wait_for_function("document.querySelector('#commission-global-save-status').textContent==='Todo guardado'")
  assert len(saves)==1,(width,len(saves))
  assert saves[0]['rows'][0]['cantidad']=='2' and saves[0]['rows'][1]['cantidad']=='1'
  page.locator('#commission-global-tab').click()
  assert page.locator('#commission-global-save-status').text_content()=='Todo guardado'
  page.locator('#commission-prices-tab').click()
  assert page.locator('#commission-prices-tab').get_attribute('aria-selected')=='true'
  assert page.locator('#commission-global-tab').get_attribute('aria-selected')=='false'
  assert page.locator('#tab-precios').is_visible() and page.locator('[data-price-cost]').text_content()=='$100.00'
  assert page.locator('[data-price-sale]').text_content()=='$150.00'
  assert page.locator('#tab-precios input:not([type=hidden])').count()==3 # search and the two editable commissions
  assert page.locator('#tab-precios form').evaluate('(form)=>form.parentElement.closest("form")===null')
  page.locator('[name="comision_1"]').fill('12.00');page.locator('[name="comision_promocion_1"]').fill('3.00')
  page.locator('#commission-global-tab').click();page.wait_for_function("document.querySelector('#commission-global-save-status').textContent==='Todo guardado'")
  assert len(price_saves)==1 and '$48.00' in page.locator('#assign-vendor-summary-total').text_content()
  page.locator('#commission-prices-tab').click()
  price_state['comision']=13;price_state['comision_promocion']=4
  page.evaluate('const oldNow=Date.now;Date.now=()=>oldNow()+31000;document.dispatchEvent(new Event("visibilitychange"))')
  page.wait_for_function("document.querySelector('[name=comision_1]').value==='13.00'")
  assert page.locator('[name="comision_promocion_1"]').input_value()=='4.00'
  page.screenshot(path=f'../tmp/commissions-prices-{width}.png',full_page=True)
  page.locator('#commission-global-tab').click();page.wait_for_function("document.querySelector('#assign-vendor-summary-total').textContent.includes('55.00')")
  page.locator('[data-tab-target="reportes"]').click();page.wait_for_function("document.querySelector('#tab-reportes').textContent.includes('Reporte de prueba')")
  page.locator('[data-tab-target="asignacion"]').click();page.locator('[data-tab-target="reportes"]').click();page.wait_for_timeout(250)
  assert len(reports)==1,(width,len(reports))
  assert not errors,errors
  print('PASS Firefox',width,'summary width',round(summary['width']),'autosave unique, balanced split, normal/promotion editable only, USD cost/price read-only, live refresh and report loaded once')
  page.close()
 browser.close()
