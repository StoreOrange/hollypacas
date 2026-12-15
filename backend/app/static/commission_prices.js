(() => {
  'use strict';
  const panel=document.getElementById('tab-precios');if(!panel)return;
  const el=id=>document.getElementById(id),rows=[...panel.querySelectorAll('[data-product-row]')];
  const items=rows.map(row=>({row,id:row.dataset.productId,search:row.dataset.search,cost:row.querySelector('[data-price-cost]'),sale:row.querySelector('[data-price-sale]'),normal:row.querySelector(`[name="comision_${row.dataset.productId}"]`),promo:row.querySelector(`[name="comision_promocion_${row.dataset.productId}"]`)}));
  let page=1,visible=[],searchTimer,controller,epoch=0,lastSync=0;
  const active=()=>!panel.hidden&&!el('tab-asignacion').classList.contains('d-none')&&!document.hidden;
  const cash=value=>value==null?'Sin tasa':'$'+Number(value).toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
  function render(){
    const term=el('product-live-filter').value.trim().toLowerCase(),matches=items.filter(item=>!term||item.search.includes(term));
    const size=Number(el('commission-product-size').value),pages=Math.max(1,Math.ceil(matches.length/size));page=Math.max(1,Math.min(page,pages));
    const subset=matches.slice((page-1)*size,page*size);visible=subset;
    const shown=new Set(subset);for(const item of items)item.row.hidden=!shown.has(item);
    el('commission-product-count').textContent=`${matches.length} productos · Página ${page} de ${pages}`;
    el('commission-product-prev').disabled=page<=1;el('commission-product-next').disabled=page>=pages;
  }
  async function sync(force=false){
    if(!active()||!visible.length||controller||(!force&&Date.now()-lastSync<30000))return;
    const request=new AbortController();controller=request;const version=epoch,timeout=setTimeout(()=>request.abort(),12000);
    el('commission-product-live').textContent='Actualizando valores…';
    try{
      const response=await fetch('/sales/comisiones/precios/estado?ids='+visible.map(item=>item.id).join(','),{headers:{Accept:'application/json'},signal:request.signal,cache:'no-store'});
      const data=await response.json();if(!response.ok||!data.ok)throw new Error('No se pudo actualizar la consulta.');
      if(version!==epoch)return;
      const current=new Map(data.rows.map(row=>[String(row.id),row])),rates={};
      for(const item of visible){
        const saved=current.get(item.id);if(!saved)continue;
        item.cost.textContent=cash(saved.costo_usd);item.sale.textContent=cash(saved.precio_venta_usd);
        if(item.row.classList.contains('table-warning')||item.row.contains(document.activeElement))continue;
        const normal=Number(saved.comision).toFixed(2),promo=saved.comision_promocion==null?'':Number(saved.comision_promocion).toFixed(2);
        if(item.normal.value!==normal||(item.promo&&item.promo.value!==promo)){
          item.normal.value=normal;if(item.promo)item.promo.value=promo;
          rates[item.id]={comision_usd:saved.comision,comision_promocion_usd:saved.comision_promocion};
        }
      }
      el('commission-product-rate').textContent=data.rate||'Sin tasa';
      if(Object.keys(rates).length)document.dispatchEvent(new CustomEvent('commission:rates-refresh',{detail:rates}));
      lastSync=Date.now();el('commission-product-live').textContent='Valores actualizados · consulta cada 30 s';
    }catch(error){el('commission-product-live').textContent=error.name==='AbortError'?'Consulta pendiente; se reintentará automáticamente.':error.message;}
    finally{clearTimeout(timeout);if(controller===request)controller=null;}
  }
  el('product-live-filter').addEventListener('input',()=>{clearTimeout(searchTimer);searchTimer=setTimeout(()=>{page=1;render();sync(true);},160);});
  for(const [id,delta] of [['commission-product-prev',-1],['commission-product-next',1]])el(id).addEventListener('click',()=>{page+=delta;render();sync(true);});
  el('commission-product-size').addEventListener('change',()=>{page=1;render();sync(true);});
  document.addEventListener('commission:prices-view',event=>{if(event.detail){render();sync();}else controller?.abort();});
  document.addEventListener('commission:prices-saved',()=>{epoch++;controller?.abort();el('commission-product-live').textContent='Comisiones guardadas';});
  document.addEventListener('visibilitychange',()=>{if(!document.hidden)sync();});
  document.addEventListener('click',event=>{if(event.target.closest('[data-tab-target="asignacion"]'))requestAnimationFrame(()=>sync());});
  setInterval(()=>sync(),30000);
  render();sync();
})();
