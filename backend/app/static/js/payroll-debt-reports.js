(() => {
 const root=document.getElementById('payrollDebtReports');if(!root)return;
 const search=root.querySelector('[data-pdr-search]'),branch=root.querySelector('[data-pdr-branch]');
 const panels=Array.from(root.querySelectorAll('[data-pdr-panel]')),tabs=Array.from(root.querySelectorAll('[data-pdr-view]'));
 let view='summary',employee=null;
 const clean=value=>String(value).normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase().trim();
 const money=cents=>(cents/100).toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
 const globalRows=Array.from(document.querySelectorAll('#deductions tr[data-payroll-debt-id]'));
 if(globalRows.length){
  const table=globalRows[0].closest('table'),wrap=table.closest('.debt-grid-wrap,.table-responsive')||table;
  const toolbar=document.createElement('div');toolbar.className='pdr-global-filter';toolbar.id='payrollDebtGlobalFilters';
  toolbar.innerHTML='<label>Filtrar empleado<input class="form-control form-control-sm" type="search" data-global-employee placeholder="Nombre o código del empleado"></label><label>Estado<select class="form-select form-select-sm" data-global-state><option value="">Pendientes y canceladas</option><option value="pending">Pendientes</option><option value="settled">Canceladas / saldadas</option></select></label><button type="button" class="btn btn-light btn-sm" data-global-clear>Limpiar</button><span class="pdr-global-count" role="status"></span>';
  wrap.before(toolbar);
  const employeeInput=toolbar.querySelector('[data-global-employee]'),stateInput=toolbar.querySelector('[data-global-state]');
  globalRows.forEach(row=>{
   const paid=row.dataset.payrollDebtState==='settled';row.classList.add(paid?'pdr-global-settled':'pdr-global-pending');
   const badge=Array.from(row.querySelectorAll('.badge')).find(item=>['ACTIVA','PAGADA','EN PAUSA','ESPERANDO'].includes(item.textContent.trim()));
   if(badge){badge.classList.remove('text-bg-primary','text-bg-success','text-bg-secondary','text-bg-warning');badge.classList.add(paid?'text-bg-success':'text-bg-warning');if(paid)badge.textContent='CANCELADA / SALDADA';else if(badge.textContent.trim()==='ACTIVA')badge.textContent='PENDIENTE';}
  });
  const filterGlobal=()=>{
   const terms=clean(employeeInput.value).split(/\s+/).filter(Boolean);let pending=0,paid=0,total=0;
   globalRows.forEach(row=>{
    row.hidden=Boolean((stateInput.value&&row.dataset.payrollDebtState!==stateInput.value)||!terms.every(term=>clean(row.dataset.payrollDebtName).includes(term)));
    if(!row.hidden){if(row.dataset.payrollDebtState==='settled')paid++;else pending++;total+=Number(row.dataset.payrollDebtBalance);}
   });
   toolbar.querySelector('[role="status"]').textContent=pending+' pendiente(s) · '+paid+' saldada(s) · Saldo C$ '+money(total);
  };
  employeeInput.addEventListener('input',filterGlobal);stateInput.addEventListener('change',filterGlobal);
  toolbar.querySelector('[data-global-clear]').addEventListener('click',()=>{employeeInput.value='';stateInput.value='';filterGlobal();});
  filterGlobal();
 }
 function render(){
  const words=clean(search.value).split(/\s+/).filter(Boolean);let count=0,total=0;
  panels.forEach(panel=>{
   panel.hidden=panel.dataset.pdrPanel!==view;
   panel.querySelectorAll('[data-pdr-row]').forEach(row=>{
    row.hidden=Boolean((employee&&row.dataset.employee!==employee)||(branch.value&&row.dataset.branch!==branch.value)||!words.every(word=>clean(row.dataset.search).includes(word)));
    if(!panel.hidden&&!row.hidden){count++;total+=Number(view==='settled'?row.dataset.applied:row.dataset.balance);}
   });
  });
  tabs.forEach(tab=>{const active=tab.dataset.pdrView===view;tab.classList.toggle('btn-primary',active);tab.classList.toggle('btn-outline-primary',!active);tab.setAttribute('aria-selected',String(active));tab.tabIndex=active?0:-1;});
  root.querySelector('[data-pdr-count]').textContent=count+' '+(view==='summary'?'empleado(s) con deuda pendiente':'deuda(s)');
  root.querySelector('[data-pdr-total]').textContent=(view==='settled'?'Total aplicado en deudas saldadas: C$ ':'Total pendiente: C$ ')+money(total);
  root.querySelector('[data-pdr-empty]').hidden=count>0;
 }
 tabs.forEach(tab=>tab.addEventListener('click',()=>{view=tab.dataset.pdrView;render();}));
 tabs.forEach((tab,index)=>tab.addEventListener('keydown',event=>{
  if(!['ArrowLeft','ArrowRight','Home','End'].includes(event.key))return;
  event.preventDefault();const next=event.key==='Home'?0:event.key==='End'?tabs.length-1:(index+(event.key==='ArrowRight'?1:-1)+tabs.length)%tabs.length;tabs[next].click();tabs[next].focus();
 }));
 search.addEventListener('input',()=>{employee=null;render();});branch.addEventListener('change',()=>{employee=null;render();});
 root.querySelector('[data-pdr-clear]').addEventListener('click',()=>{search.value='';branch.value='';employee=null;render();});
 root.querySelectorAll('[data-pdr-employee]').forEach(button=>button.addEventListener('click',()=>{employee=button.dataset.pdrEmployee;search.value=button.closest('tr').querySelector('strong').textContent;view='pending';render();}));
 root.querySelector('[data-pdr-export]').addEventListener('click',()=>{
  const panel=panels.find(panel=>!panel.hidden),table=panel.querySelector('table');
  const quote=value=>'"'+(/^[=+\-@\t\r]/.test(value)?"'":'')+value.replaceAll('"','""')+'"';
  const lines=[Array.from(table.querySelectorAll('thead th:not(.pdr-action)')).map(cell=>quote(cell.textContent.trim())).join(',')];
  table.querySelectorAll('tbody tr:not([hidden])').forEach(row=>lines.push(Array.from(row.querySelectorAll('td:not(.pdr-action)')).map(cell=>quote(cell.textContent.trim().replace(/\s+/g,' '))).join(',')));
  const url=URL.createObjectURL(new Blob(['\ufeff'+lines.join('\r\n')],{type:'text/csv;charset=utf-8;'})),link=document.createElement('a');link.href=url;link.download='deudas-planilla-'+view+'.csv';link.click();setTimeout(()=>URL.revokeObjectURL(url),1000);
 });
 render();
})();
