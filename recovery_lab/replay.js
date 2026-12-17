'use strict';
const $=id=>document.getElementById(id);
if(!data||!data?.traces?.length||!data?.trials?.length||!data?.contention?.length||!data?.boundaries?.length){
 document.querySelector('.tide').innerHTML='<section class="glass" style="grid-column:1/-1"><h1>未加载实验记录</h1><p class="subline">请打开生成的 report.html，或运行 python -B -m recovery_lab 重新生成页面。</p></section>';
}else{
 Tide.init();
 const {all,icon}=Tide;
 const steps=['first','repeat','fresh','joined'],titles=['首次查询','同事务复查','新事务查询','退出后查询'];
 const groups={A:'提交前退出',B:'提交后退出',C:'延迟提交'};
 const types={F:'首查时读表',S:'提前读过空表'};
 const plans={stop:'停止补发',blind:'直接补发一次',first:'首次查空就补发',repeat:'同事务复查后补发',fresh:'换新事务查空再补发',joined:'确认退出后重新查询',keyed:'按同一键补发，接收端去重'};
 const explain={A:'原进程在提交前退出，写入已撤销。收件箱里确实没有这条告警。',BF:'告警已经写入。第一次查表时，查询方就读到了已提交的收件记录。',BS:'告警已经写入，前两次查询却还在读旧快照。',C:'第三次查询时原请求还没提交，直到第四次才看到这条记录。'};
 const headings={order:['发送前记，还是发送后记？','四种方案使用同一套接管规则。切换故障位置，看账本和收件箱什么时候不一致。'],lab:['告警补发实验','没有收到回执，查不到收件记录就能重发吗？'],pair:['同样查空三次，后果为什么不同？','比较 AF 与 CF。假设接收端不会去重，你会选择补发还是停下？'],lock:['写锁能阻止重复吗？','让第二个连接在原事务尚未提交时真正写入，观察锁释放后发生的事。']};
 let page='lab',chosen='BS',round=1,policy='repeat',playing=-1,timer=0,pairDecision='blind';
 const get=(key=chosen)=>data.traces.find(t=>t.case===key&&t.round===round);
 const effect=(key=chosen,p=policy)=>data.trials.find(t=>t.case===key&&t.round===round&&t.policy===p);
 const status=n=>n>1?'warning':n===0?'negative':'positive';
 const label=n=>n>1?'重复收件':n===0?'漏收告警':'恰好一条';
 const codes=['AF','AS','BF','BS','CF','CS'];
 for(let i=1;i<=data.rounds;i++)for(const id of ['round','mobround'])$(id).add(new Option('第 '+i+' 轮',i));
 for(const k of codes){
  const name=groups[k[0]],b=document.createElement('button');b.className='navitem caseitem';b.dataset.k=k;
  b.title=name+'，'+types[k[1]];b.innerHTML='<b>'+k+'</b>'+name+' · '+(k[1]==='F'?'首查':'预读')+icon('check');b.onclick=()=>navigate('lab',k);$('cases').append(b);
  $('mobilecase').add(new Option(k+'　'+name+' · '+(k[1]==='F'?'首查':'预读'),k));
 }
 for(let k in plans)$('plan').add(new Option(plans[k],k));
 $('env').textContent=data.rounds+' 轮 · '+data.traces.length+' 条主实验轨迹';
 $('base').textContent='每种策略试算 '+data.traces.length+' 条轨迹。选择下方任一行，可在上方查看对应结果。';
 for(const r of data.summary){
  const good=r.cases-r.duplicate-r.missing;
  const b=document.createElement('button');b.className='meterrow';b.dataset.p=r.policy;
  b.innerHTML='<span class="rname">'+plans[r.policy]+'</span><span class="meter" aria-hidden="true">'+[good,r.duplicate,r.missing].map((v,i)=>v?'<i class="'+['ok','dup','miss'][i]+'" style="width:'+100*v/r.cases+'%"></i>':'').join('')+'</span><span>'+r.retry+'</span><span>'+good+'</span><span class="'+(r.duplicate?'warning':'')+'">'+r.duplicate+'</span><span class="'+(r.missing?'negative':'')+'">'+r.missing+'</span>';
  b.setAttribute('aria-label',plans[r.policy]+'，补发 '+r.retry+' 次，恰好一条 '+good+'，重复 '+r.duplicate+'，漏收 '+r.missing);
  b.onclick=()=>{choose(r.policy);if($('trace').getBoundingClientRect().top<0){$('what').scrollIntoView({block:'start'});$('plan').focus({preventScroll:true})}};
  $('rows').append(b)
 }
 for(const [i,key] of steps.entries()){
  const b=document.createElement('button');b.className='phase';b.dataset.step=key;
  b.innerHTML='<span class="orb"></span><b>'+titles[i]+'</b><small></small>';b.onclick=()=>choose(key);$('trace').append(b)
 }
 function choose(p){stop();policy=p;renderLab()}
 function stop(){clearInterval(timer);playing=-1}
 function navigate(view,k=chosen){
  stop();page=view;chosen=k;render();window.scrollTo(0,0)
 }
 function renderLab(){
  const t=get(),r=effect(),short=chosen[0],from=steps.indexOf(policy);
  $('tag').textContent=chosen;$('what').textContent=groups[short]+'，'+types[chosen[1]];
  $('desc').textContent=explain[chosen]||explain[short];
  $('plan').value=policy;
  $('play').innerHTML=playing>=0?icon('pause')+'结束播放':icon('play')+'播放过程';
  all('.phase').forEach((b,i)=>{
   const count=t[steps[i]],active=(playing<0?from:playing)===i;
   b.className='phase'+(count?' seen':'')+(active?' picked':'')+(playing>=0&&i>playing?' quiet':'');
   b.querySelector('.orb').textContent=(playing>=0&&i>playing)?'·':count;
   b.querySelector('small').textContent=(playing>=0&&i>playing)?'等待读取':active?(playing>=0?'当前步骤':'决策依据'):['Q1','Q2','Q3','Q4'][i]+' · '+count+' 条';
   b.setAttribute('aria-label',titles[i]+'，看到 '+count+' 条。使用这一步决定是否补发');
   b.setAttribute('aria-pressed',i===from);
  });
  all('[data-p]').forEach(b=>b.setAttribute('aria-pressed',b.dataset.p===policy));
  let note=policy==='keyed'?(t.original?'已存在同键收件记录，重试时跳过重复插入。':'同键记录不存在，本次重试成功写入。'):policy==='stop'?'不再发送，保留原始收件结果。':policy==='blind'?'不查询，直接再次写入一条告警。':t[policy]?'已查到收件记录，无需再次写入。':t.original?'查询时没看到记录，补发后多出一条。':'查询结果为空，补发填补了缺失的告警。';
  $('effect').className='row '+status(r.final);
  $('effect').innerHTML=icon(r.final===1?'check':'alert')+label(r.final)+'，最终 '+r.final+' 条';
  $('note').textContent=note;
  let reason=(chosen[1]==='S'?'快照固定在写入前':'快照在首次查询时建立')+'。原始收件 '+t.original+' 条，'+(r.retry?'发起一次补发。':'未发起补发。');
  if(playing>=0){
    $('effect').className='row';$('effect').textContent=titles[playing]+' · 查到 '+t[steps[playing]]+' 条';
    $('note').textContent=[chosen[1]==='S'?'继续读取预先保存的空快照。':'第一次查询才固定当前数据快照。','仍使用刚才那份快照，读数没有变化。',short==='C'?'换了新快照，原请求却还没提交。':'结束原事务，重新查看已提交的记录。',short==='A'?'进程已退出，原来的插入没有提交。':'确认原进程已退出，重新查询得到一条。'][playing];
    reason='第 '+(playing+1)+' 步，共 4 步。播放结束后显示策略结果。';
  }
  $('reason').innerHTML=icon('info')+'<span>'+reason+'</span>'
 }
 function renderPair(){
  $('pair').innerHTML='<section class="glass"><div class="bar wrap"><h2>只根据前三次查询作决定</h2><div class="tabstrip"><button data-test="blind" aria-pressed="'+(pairDecision==='blind')+'">补发一次</button><button data-test="stop" aria-pressed="'+(pairDecision==='stop')+'">停止补发</button></div></div></section><div class="grid2">'+['AF','CF'].map(k=>{
   const t=get(k),e=effect(k,pairDecision);
   return '<section class="glass splitcard textflow"><h2>'+k+'　'+groups[k[0]]+'</h2><div class="stepread">'+steps.map((a,i)=>'<div><small>'+['首查','复查','换事务','退出后'][i]+'</small><b>'+t[a]+'</b></div>').join('')+'</div><strong class="'+status(e.final)+'">'+label(e.final)+' · '+e.final+' 条</strong><p>'+explain[k[0]]+'</p><button class="btn cta" data-back="'+k+'">回放 '+k+icon('next')+'</button></section>'
  }).join('')+'</div><section class="glass textflow"><h2>为什么没有一个选项能同时答对？</h2><p>前三次都是零，但 AF 需要补发，CF 的原请求会在稍后提交。仅看这三个数字，无法区分这两种情况。第四次查询额外用到了“原写入确实结束了”这个条件。</p></section>';
  all('[data-test]').forEach(b=>b.onclick=()=>{pairDecision=b.dataset.test;renderPair();document.querySelector('[data-test="'+pairDecision+'"]').focus({preventScroll:true})});
  all('[data-back]').forEach(b=>b.onclick=()=>{policy=pairDecision;navigate('lab',b.dataset.back)})
 }
 function renderLock(){
  const rows=data.contention.filter(t=>t.round===round),busy=data.contention.filter(t=>t.busy==='SQLITE_BUSY').length;
  $('lock').innerHTML='<section class="glass textflow"><div class="row"><span class="pill">CF</span><h2>第一次补发撞上写锁</h2></div><p>第三次查询还是空的。这次直接用第二个连接尝试写入，等待时间设为零。原事务尚未提交，另一个连接拿不到写锁。</p><div class="stepread">'+[['先写入','未提交'],['再查询','0 条'],['尝试补发','忙'],['放行原写入','1 条']].map(v=>'<div><small>'+v[0]+'</small><b>'+v[1]+'</b></div>').join('')+'</div><p class="pulse">独立补充实验共 '+data.contention.length+' 次，首次补发有 '+busy+' 次返回 SQLITE_BUSY。下表为第 '+round+' 轮。</p></section><section class="glass sheet"><h2>锁释放后的三种选择</h2><div class="lockrow small muted"><span>处理方式</span><span>原收件</span><span>新增</span><span>最终</span></div>'+rows.map(r=>'<div class="lockrow"><b>'+({stop:'不再重试',retry:'普通重试',keyed:'按键去重重试'}[r.policy])+'</b><span>'+r.original+' 条</span><span>'+r.added+' 条</span><span class="'+status(r.final)+'"><b>'+r.final+' 条</b></span></div>').join('')+'<p class="minor">锁只阻止了当时的写入。本组原事务最终全部提交，不能推断遇到写锁就该停止重试。该组不计入主实验。</p></section>'
 }
 const points={
  committed:['提交后崩溃','收件已经落盘，但发送进程没来得及记结果。此时接管，重发会发生什么？','后记组的首次调用没有留下尝试记录。无去重时，接管后账本只有一次尝试，收件箱却有两条。'],
  before:['写入前崩溃','进程刚进入发送函数就退出，接收端还没有写入。','先占位且无去重的方案停在待核对，避免盲目重发的同时也留下了漏收。'],
  uncommitted:['提交前崩溃','收件端已执行插入，进程在提交前退出，未提交的记录被撤销。','原写入没有生效。与写入前退出相同，先占位且无去重时，接管者无法自动恢复这条消息。'],
  timeout:['捕获超时','收件端已经提交。这次进程仍存活，能把超时写回账本。','后记模型对明确捕获的超时保留未知，即使对方支持去重也不会主动重试。先记且按键重试的方案取得了确认。'],
  ok:['正常返回','收件端提交并返回确认，进程完成发送登记。','没有中断时四种方案都成功。这也说明，正常路径无法区分恢复能力。']
 };
 const schemes={late:'发送后记账',reserve:'发送前占位',late_key:'发送后记账',reserve_key:'发送前占位'};
 const stateLabels={delivery_unknown:'待核对',delivered:'已确认',leased:'租约中',retry_wait:'待重试'};
 let point='committed';
 function renderOrder(){
  const rows=data.boundaries.filter(r=>r.point===point&&r.round===round);
  const [name,prompt,interpretation]=points[point];
  $('order').innerHTML='<section class="glass stack"><div class="bar wrap"><h2>选择中断位置</h2><span class="pill">第 '+round+' 轮</span></div>'+
    '<div class="tabstrip pointbar">'+Object.keys(points).map(k=>'<button data-point="'+k+'" aria-pressed="'+(point===k)+'">'+points[k][0]+'</button>').join('')+'</div>'+
    '<p>'+prompt+'</p></section>'+
    '<section class="glass sheet"><h2>'+name+'，接管前后对照</h2><p class="subline">读数为本地实测。收件端是否去重与发送端何时记账分开比较。</p>'+
    '<div class="record head small muted"><span>发送顺序</span><span>收件去重</span><span>接管前状态</span><span>初始收件</span><span>再发一次</span><span>累计记账</span><span>最终收件</span><span>终态</span></div>'+
    rows.map(r=>{
      const fields=[schemes[r.scheme],r.scheme.endsWith('_key')?'按键去重':'无去重',stateLabels[r.initial],r.received_before+' 条',r.reclaimed?'是':'否',r.recorded_after+' 次',r.final+' 条',stateLabels[r.final_state]];
      const labels=['发送顺序','收件去重','接管前状态','初始收件','再发一次','累计记账','最终收件','终态'];
      return '<div class="record" data-scheme="'+r.scheme+'">'+fields.map((f,j)=>'<span class="'+(j===6?status(r.final):'')+'"><small>'+labels[j]+'</small>'+f+'</span>').join('')+'</div>'
    }).join('')+
    '<p class="pulse minor">'+interpretation+'</p></section>'+
    '<section class="glass textflow"><h2>这四组分别验证什么？</h2><p>普通路径在发送函数返回或抛出可处理的超时后记账。先占位路径先保存尝试，再按接收端能力决定能否重发。两个“按键去重”组从第一次写入起就使用相同的唯一约束。</p><p>固定时钟推进到租约到期，最多允许一次接管重发。累计记账只数持久化的尝试，不能据此反推实际调用总数。</p><p class="small">本组 '+data.boundaries.length+' 次独立运行，含正常对照。比较的是提炼出的处理机制，未连接真实消息服务。</p></section>';
  all('[data-point]').forEach(b=>b.onclick=()=>{point=b.dataset.point;renderOrder();document.querySelector('[data-point="'+point+'"]').focus({preventScroll:true})})
 }


 function render(){
  $('title').textContent=headings[page][0];$('intro').textContent=headings[page][1];
  $('round').value=$('mobround').value=String(round);$('mobilecase').value=chosen;$('mobchoose').hidden=page!=='lab';
  all('[data-view]').forEach(b=>{const current=b.dataset.view===page;if(current)b.setAttribute('aria-current','page');else b.removeAttribute('aria-current');$(b.dataset.view).hidden=!current});
  all('.caseitem').forEach(b=>{const active=page==='lab'&&b.dataset.k===chosen;b.setAttribute('aria-pressed',active);b.querySelector('svg').style.visibility=active?'visible':'hidden'});
  $('foot').textContent='SQLite '+data.sqlite+'　/　Python '+data.python+'　/　离线回放';
  if(page==='lab')renderLab();else if(page==='pair')renderPair();else if(page==='order')renderOrder();else renderLock();
 }
 all('[data-view]').forEach(b=>b.onclick=()=>navigate(b.dataset.view));
 $('play').onclick=()=>{if(playing>=0){stop();renderLab();return}playing=0;renderLab();timer=setInterval(()=>{if(++playing>3)stop();renderLab()},1900)};
 $('start').onclick=()=>{$('guide').close();policy='repeat';navigate('lab','BS')};
 $('mobilecase').onchange=e=>navigate('lab',e.target.value);
 $('round').onchange=$('mobround').onchange=e=>{stop();round=+e.target.value;render()};
 $('plan').onchange=e=>choose(e.target.value);
 $('download').onclick=()=>{
  const rows=page==='order'?data.boundaries:page==='lock'?data.contention:page==='pair'?data.trials.filter(t=>['AF','CF'].includes(t.case)&&['stop','blind'].includes(t.policy)):data.trials;
  const csv=[Object.keys(rows[0]),...rows.map(r=>Object.values(r))].map(r=>r.join(',')).join('\r\n');
  const a=document.createElement('a');a.download='sentinel-'+page+'.csv';a.href=URL.createObjectURL(new Blob(['\uFEFF'+csv],{type:'text/csv;charset=utf-8'}));a.click();setTimeout(()=>URL.revokeObjectURL(a.href),5000)
 };
 render()
}
