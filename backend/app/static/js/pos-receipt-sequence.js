/* Each copy owns an immutable document and one spooler job (one Epson cut). */
window.hollPrintReceipts=(receipts,report)=>{
 // Keep delays on the cash window rather than its offscreen ticket frame.
 const later=(callback,ms)=>window.parent.setTimeout(callback,ms);
 const cancel=id=>window.parent.clearTimeout(id);
 let finished=false,index=0,timeout=null;
 const progress=()=>{if(!finished)report('PROGRESS');};
 const done=status=>{if(finished)return;finished=true;cancel(timeout);report(status);};
 const delay=ms=>new Promise(resolve=>later(resolve,ms));
 async function prepare(receipt){
  const frame=document.createElement('iframe');frame.title='Ejemplar POS '+(index+1);frame.tabIndex=-1;frame.setAttribute('aria-hidden','true');
  frame.style.cssText='position:fixed;left:-10000px;top:0;width:320px;height:600px;border:0;';
  const layout=document.implementation.createHTMLDocument('Comprobante POS');
  const base=layout.createElement('base');base.href=document.baseURI;layout.head.prepend(base);
  document.head.querySelectorAll('style,link[rel="stylesheet"]').forEach(source=>{
   const clone=source.cloneNode(true);if(clone.tagName==='LINK')clone.href=source.href;layout.head.append(clone);
  });
  const receiptCopy=receipt.cloneNode(true);receiptCopy.style.setProperty('display','block','important');layout.body.append(receiptCopy);
  // Use a complete, immutable document rather than rewriting a live browsing context.
  const ready=new Promise(resolve=>frame.addEventListener('load',resolve,{once:true}));
  frame.srcdoc='<!doctype html>'+layout.documentElement.outerHTML;document.body.append(frame);
  await Promise.race([ready,delay(5000)]);
  if(finished)return null;
  const doc=frame.contentDocument,copy=doc.querySelector('.ticket');if(!copy)throw Error('Ejemplar no disponible');
  await Promise.race([Promise.all([...Array.from(doc.images).map(image=>image.decode?image.decode().catch(()=>{}):Promise.resolve()),doc.fonts?.ready]),delay(5000)]);
  if(finished)return null;
  const height=copy.getBoundingClientRect().height;if(!height)throw Error('Ejemplar sin contenido');
  const style=doc.createElement('style');style.textContent=`@page{size:80mm ${Math.ceil(height*25.4/96+3)}mm;margin:.5mm 2mm}html,body{background:white}`;doc.head.append(style);
  void copy.offsetHeight;await delay(100);
  return frame;
 }
 async function next(){
  if(finished)return;
  progress();
  try{
   const frame=await prepare(receipts[index]);if(!frame||finished)return;
   const target=frame.contentWindow;let before=false,after=false,returned=false,settling=false;
   const complete=()=>{
    if(finished||!before||!after||!returned||settling)return;
    settling=true;
    // Firefox may emit afterprint when it has only created its print clone.
    // Keep this document unchanged and let the native print cycle unwind.
    later(()=>{
     if(finished)return;cancel(timeout);progress();index++;
     if(index===receipts.length)done('SENT');else next();
    },1250);
   };
   target.addEventListener('beforeprint',()=>{before=true;},{once:true});
   target.addEventListener('afterprint',()=>{after=true;complete();},{once:true});
   timeout=later(()=>done('UNKNOWN'),35000);progress();
   try{target.print();returned=true;complete();}catch(error){done('UNKNOWN');}
  }catch(error){done('UNKNOWN');}
 }
 if(!receipts.length){done('UNKNOWN');return;}next();
};
