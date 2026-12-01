"""Firefox regression: immutable copy documents, early afterprint and ignored calls."""
from pathlib import Path
from playwright.sync_api import sync_playwright

source=Path('app/static/js/pos-receipt-sequence.js').read_text()
with sync_playwright() as p:
 browser=p.firefox.launch(headless=True)
 for mode in ['success','missing_before','missing_after','throw']:
  context=browser.new_context();context.add_init_script('''window.print=()=>{
   const owner=parent;
   owner.calls=owner.calls||[];
   if(owner.mode==='throw')throw Error('Printer unavailable');
   if(owner.lastPrint&&Date.now()-owner.lastPrint<1000){owner.ignored=(owner.ignored||0)+1;return;}
   owner.lastPrint=Date.now();
   if(owner.mode!=='missing_before')dispatchEvent(new Event('beforeprint'));
   owner.calls.push({label:document.querySelector('[data-pos-copy-label]').textContent,at:Date.now()});
   if(owner.mode!=='missing_after')dispatchEvent(new Event('afterprint'));
   setTimeout(()=>owner.snapshots.push({label:document.querySelector('[data-pos-copy-label]').textContent,count:document.querySelectorAll('.ticket').length,money:document.querySelectorAll('.pos-money').length}),150);
  };''')
  page=context.new_page();errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
  html='<html><head><style>.ticket{width:76mm;padding:5px;font-size:12px}</style></head><body>'+''.join('<div class="ticket"><b data-pos-copy-label>'+label+'</b><p>Factura de prueba</p>'+('' if label=='EXCLUSIVA DE BODEGA' else '<span class="pos-money">C$ 150.00</span>')+'</div>' for label in ['ORIGINAL','COPIA','EXCLUSIVA DE BODEGA'])+'</body></html>'
  context.route('https://pos.test/fixture',lambda r:r.fulfill(content_type='text/html',body=html));page.goto('https://pos.test/fixture')
  page.evaluate('(mode)=>{window.mode=mode;window.events=[];window.snapshots=[];}',mode)
  page.add_script_tag(content=source if mode=='success' else source.replace(',35000);',',800);'))
  page.evaluate("hollPrintReceipts([...document.querySelectorAll('.ticket')],status=>events.push(status))")
  page.wait_for_function("events.includes('SENT')||events.includes('UNKNOWN')",timeout=15000)
  if mode=='success':
   assert page.evaluate('events.at(-1)')=='SENT';calls=page.evaluate('calls');assert [x['label'] for x in calls]==['ORIGINAL','COPIA','EXCLUSIVA DE BODEGA']
   assert all(calls[i+1]['at']-calls[i]['at']>=1250 for i in range(2)),calls
   assert not page.evaluate('window.ignored||0');snapshots=page.evaluate('snapshots');assert [x['label'] for x in snapshots]==['ORIGINAL','COPIA','EXCLUSIVA DE BODEGA']
   assert all(x['count']==1 for x in snapshots) and snapshots[-1]['money']==0
   assert page.locator('iframe').count()==3
   assert all(frame.evaluate('document.querySelectorAll(".ticket").length')==1 for frame in page.frames[1:])
  else:assert page.evaluate('events.at(-1)')=='UNKNOWN' and len(page.evaluate('window.calls||[]'))<=1
  assert not errors,errors;context.close();print('PASS',mode,flush=True)
 browser.close()
print('No native printing: simulated Firefox cycles only.')
