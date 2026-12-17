/* Tide v1. Plain HTML, SVG strokes and native controls, no storage or remote calls. */
window.Tide=(()=>{
 const paths={
 pulse:'M2 12h5l3-8 4 16 3-8h5',
 layers:'M2 7l10-5 10 5-10 5L2 7zm0 5 10 5 10-5M2 17l10 5 10-5',
 book:'M12 6C9 4 5 4 2 5v14c3-1 7-1 10 1 3-2 7-2 10-1V5c-3-1-7-1-10 1v14',
 compare:'M4 7h16l-4-4m4 14H4l4 4',
 activity:'M4 4v16h16M8 15l4-5 3 2 5-7',
 replay:'M3 11a9 9 0 1 1 2 7m-2-7V5m0 6h6m3-4v5l3 2',
 lock:'M6 10h12a2 2 0 0 1 2 2v7a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2v-7a2 2 0 0 1 2-2M8 10V7a4 4 0 1 1 8 0v3m-4 5v2',
 moon:'M20.8 13.5A9 9 0 0 1 10.5 3.2a9 9 0 1 0 10.3 10.3Z',
 sun:'M17 12a5 5 0 1 1-10 0 5 5 0 0 1 10 0M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1.5 1.5M17.5 17.5L19 19M5 19l1.5-1.5m11-11L19 5',
 info:'M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0M12 11v6m0-10v.2',
 close:'M6 6l12 12M6 18L18 6', down:'M6 9l6 6 6-6', next:'M9 5l7 7-7 7',
 check:'M4 12l5 5L20 6', plus:'M5 12h14M12 5v14',search:'M17 10a7 7 0 1 1-14 0 7 7 0 1 1 14 0m-2 5 6 6',
 play:'M6 4l13 8-13 8z',pause:'M8 5v14m8-14v14',
 bell:'M5 10a7 7 0 0 1 14 0v4l2 3H3l2-3zm5 10q2 2 4 0',
 alert:'M10.3 4a2 2 0 0 1 3.4 0l8.1 14a2 2 0 0 1-1.7 3H3.9a2 2 0 0 1-1.7-3zM12 9v5m0 3v.2',
 arrow:'M3 12h18m-6-6 6 6-6 6',download:'M12 3v12m-5-5 5 5 5-5M4 15v5h16v-5',
 grid:'M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z',
 tray:'M3 15l3-11h12l3 11v5H3zm0 0h6q3 5 6 0h6', bookmark:'M6 3h12v18l-6-4-6 4z',
 sliders:'M3 6h4m4 0h10M3 18h10m4 0h4M11 6a2 2 0 1 1-4 0 2 2 0 0 1 4 0m6 12a2 2 0 1 1-4 0 2 2 0 0 1 4 0',
 edit:'M14 6l4 4M4 16L17 3l4 4L8 20l-5 1z',folder:'M2 6a2 2 0 0 1 2-2h5l3 3h8a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2z'
 };
 const icon=name=>'<svg class="icon" viewBox="0 0 24 24" aria-hidden="true"><path d="'+(paths[name]||paths.info)+'"/></svg>';
 const all=(q,base=document)=>[...base.querySelectorAll(q)];
 function theme(t){document.documentElement.dataset.theme=t;for(let b of all('[data-theme-toggle]')){
  const text=t==='dark'?'切换至浅色':'切换至深色';
  b.innerHTML=icon(t==='dark'?'sun':'moon');b.title=text;b.setAttribute('aria-label',text)
 }}
 function init(){
  all('[data-icon]').forEach(n=>n.innerHTML=icon(n.dataset.icon));
  theme(document.documentElement.dataset.theme||'light');
  all('[data-theme-toggle]').forEach(b=>b.onclick=()=>theme(document.documentElement.dataset.theme==='dark'?'light':'dark'));
  all('[data-open]').forEach(b=>b.onclick=()=>document.getElementById(b.dataset.open).showModal());
  all('[data-close]').forEach(b=>b.onclick=()=>b.closest('dialog').close());
  all('dialog').forEach(d=>d.addEventListener('click',e=>{if(e.target===d){const r=d.getBoundingClientRect();if(e.clientX<r.left||e.clientX>r.right||e.clientY<r.top||e.clientY>r.bottom)d.close()}}))
 }
 return {init,icon,theme,all}
})();
