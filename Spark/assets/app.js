document.addEventListener('DOMContentLoaded',()=>{
  const body=document.body;
  const root=document.documentElement;
  const themeSelect=document.querySelector('#theme-picker');
  const validThemes=['databricks','midnight','ocean','warm-paper'];
  const params=new URLSearchParams(window.location.search);
  let saved='databricks';
  try{saved=localStorage.getItem('spark-guide-theme')||'databricks'}catch(e){}
  const requested=(params.get('theme')||saved||'databricks').toLowerCase();

  function rememberThemeInLinks(theme){
    document.querySelectorAll('a[href]').forEach(a=>{
      const raw=a.getAttribute('href');
      if(!raw||raw.startsWith('#')||/^[a-z][a-z0-9+.-]*:/i.test(raw)||raw.startsWith('//')||raw.startsWith('/'))return;
      // Keep anchors and local file navigation portable, while passing the
      // selected theme to the next page (works even when opened as file://).
      const hashAt=raw.indexOf('#');
      const beforeHash=hashAt>=0?raw.slice(0,hashAt):raw;
      const hash=hashAt>=0?raw.slice(hashAt):'';
      if(!/\.html(?:\?|$)/i.test(beforeHash))return;
      const qAt=beforeHash.indexOf('?');
      const path=qAt>=0?beforeHash.slice(0,qAt):beforeHash;
      const params=new URLSearchParams(qAt>=0?beforeHash.slice(qAt+1):'');
      params.set('theme',theme);
      a.setAttribute('href',path+'?'+params.toString()+hash);
    });
  }

  function applyTheme(theme, updateAddress=true){
    if(!validThemes.includes(theme))theme='databricks';
    root.dataset.theme=theme;
    if(themeSelect)themeSelect.value=theme;
    try{localStorage.setItem('spark-guide-theme',theme)}catch(e){}
    const meta=document.querySelector('meta[name="theme-color"]');
    const colors={databricks:'#15243a',midnight:'#070c16',ocean:'#082b37','warm-paper':'#342a22'};
    if(meta)meta.setAttribute('content',colors[theme]);
    rememberThemeInLinks(theme);
    if(updateAddress&&window.history&&window.history.replaceState){
      try{const u=new URL(window.location.href);u.searchParams.set('theme',theme);window.history.replaceState({},'',u.toString())}catch(e){}
    }
  }
  applyTheme(requested,false);
  if(themeSelect)themeSelect.addEventListener('change',()=>applyTheme(themeSelect.value));

  const toggle=document.querySelector('.mobile-toggle');
  if(toggle)toggle.addEventListener('click',()=>body.classList.toggle('nav-open'));
  const search=document.querySelector('.search input');
  const nav=document.querySelector('.nav-list');
  const guideNav=document.querySelector('.guide-nav');
  if(search&&nav){
    const links=[...nav.querySelectorAll('a')];
    search.addEventListener('input',()=>{
      const q=search.value.trim().toLowerCase();let count=0;
      if(q&&guideNav)guideNav.open=true;
      links.forEach(a=>{const hit=a.textContent.toLowerCase().includes(q);a.style.display=hit?'flex':'none';if(hit)count++});
      nav.classList.toggle('no-results',count===0);
      const empty=guideNav&&guideNav.nextElementSibling;
      if(empty&&empty.classList.contains('empty-search'))empty.style.display=count===0?'block':'none';
    });
  }
  document.querySelectorAll('.sidebar a').forEach(a=>a.addEventListener('click',()=>body.classList.remove('nav-open')));


  // Render Mermaid diagrams only on pages that contain them. If the CDN is
  // unavailable (for example, when reading offline), the source remains visible.
  const mermaidNodes=[...document.querySelectorAll('.markdown-body pre.mermaid')];
  if(mermaidNodes.length){
    import('https://cdn.jsdelivr.net/npm/mermaid@12/dist/mermaid.esm.min.mjs')
      .then(({default:mermaid})=>{
        mermaid.initialize({
          startOnLoad:false,
          securityLevel:'strict',
          theme:'base',
          flowchart:{useMaxWidth:true,htmlLabels:false,curve:'basis'},
          sequence:{useMaxWidth:true}
        });
        return mermaid.run({nodes:mermaidNodes});
      })
      .catch(()=>mermaidNodes.forEach(node=>node.classList.add('mermaid-fallback')));
  }


  // Improve long-form reading: emphasize takeaway paragraphs, label reference sections,
  // wrap any future tables, and add a copy action to each code sample.
  document.querySelectorAll('.markdown-body h2, .markdown-body h3').forEach(h=>{
    const title=h.textContent.toLowerCase();
    if(/configuration reference|quick reference|api quick reference|common errors catalog|optional platform reference/.test(title)){
      h.classList.add('reference-section-heading');
    } else if(/advanced|internals|deep dive/.test(title)) {
      h.classList.add('advanced-section-heading');
    }
  });

  const takeawayLabels=/^(default decision|interview summary|practical guidance|key point|key idea|takeaway|rule of thumb|important|remember|common misconception|common incorrect mental models to avoid|teaching point|what not to do)\s*:/i;
  document.querySelectorAll('.markdown-body p').forEach(p=>{
    const first=p.firstElementChild;
    if(first && first.tagName==='STRONG' && takeawayLabels.test(first.textContent.trim())) p.classList.add('key-point');
  });

  document.querySelectorAll('.markdown-body table').forEach(table=>{
    if(!table.parentElement.classList.contains('table-wrap')){
      const wrap=document.createElement('div');
      wrap.className='table-wrap';
      table.parentNode.insertBefore(wrap,table);
      wrap.appendChild(table);
    }
  });

  function fallbackCopy(text){
    const field=document.createElement('textarea');
    field.value=text; field.setAttribute('readonly','');
    field.style.position='fixed'; field.style.opacity='0'; field.style.pointerEvents='none';
    document.body.appendChild(field); field.select();
    let ok=false;
    try{ok=document.execCommand('copy')}catch(e){}
    field.remove();
    return ok;
  }
  document.querySelectorAll('.markdown-body pre:not(.mermaid)').forEach(pre=>{
    const code=pre.querySelector('code');
    if(!code || pre.querySelector('.code-copy')) return;
    const button=document.createElement('button');
    button.type='button'; button.className='code-copy'; button.textContent='Copy code';
    button.setAttribute('aria-label','Copy code block');
    button.addEventListener('click',async()=>{
      const text=code.innerText || code.textContent || '';
      let copied=false;
      try{
        if(navigator.clipboard && window.isSecureContext){ await navigator.clipboard.writeText(text); copied=true; }
      }catch(e){}
      if(!copied) copied=fallbackCopy(text);
      button.textContent=copied?'Copied':'Select code';
      if(copied) window.setTimeout(()=>{button.textContent='Copy code'},1300);
    });
    pre.appendChild(button);
  });

});
