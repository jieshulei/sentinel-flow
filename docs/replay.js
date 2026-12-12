const $ = selector => document.querySelector(selector);
const {input_events: inputs, first_decisions: decisions, worker_takeovers: workers,
       outbox, attempts, simulated_receiver: inbox} = window.ledger;
const [first, healthy, uncertain, repaired] = decisions;
const [sent, pending, cancelled] = outbox;
const [a,b,c,d,e,f] = workers;
const [,late,verified,current,report,repair] = inputs;
const cases = [
  {
    name:"进程崩溃", question:"接收端已收件，发送进程突然退出。重试会发两条吗？",
    alert:sent, decisions:[first], workers:[a,b], inputs:[],
    steps:[
      [first.cutoff,"报告缺失，告警入队",1,"系统记录状态未知，并在同一个事务里保存告警。"],
      [a.acquired_at,"进程 A 领取告警并发送",2,"本次发送带有稳定的消息标识，接收端支持按标识去重。"],
      [inbox[0].received_at,"收件成功，A 写回执前退出",3,"接收端已提交记录，发送端只留下了尝试记录。此时无法仅凭发送端判断是否送达。"],
      [b.acquired_at,"进程 B 接管，用原标识重试",3,"接收端发现标识已存在，返回原回执。B 用新的领取令牌写回结果。去重依赖接收端支持幂等。"]
    ], result:"重试一次，只收到一条"
  },{
    name:"报告迟到", question:"迟到的报告能补上数据，还能改写当时的判断吗？",
    decisions:[first,healthy], workers:[], inputs:inputs.slice(0,4),
    steps:[
      [first.cutoff,"超过截止时间，状态未知",0,"这一分钟没有按时收到报告。缺少数据，不能推断任务失败或成功。"],
      [late.observed_at,"补报 "+late.indexed+" 份文档",1,"迟到的数据单独保存。此时尚未核验，不能直接用作下一轮基线。"],
      [verified.observed_at,"独立档案核验通过",2,"核验通过后，后续判断可以使用补报的计数。原判断仍是 unknown。"],
      [healthy.cutoff,"下一轮统计新增文档",3,"本轮共 "+current.indexed+" 份，减去核验过的 "+verified.indexed+" 份。10:00 的记录仍然说明当时为什么会触发告警。"]
    ], result:"保留历史，恢复增量计算"
  },{
    name:"回执丢失",question:"接收端不支持去重，还能安全地自动重发吗？",
    alert:pending, decisions:[uncertain], workers:[c,d], inputs:[],
    steps:[
      [uncertain.cutoff,"缺少同步报告，生成告警",1,"这次使用不支持幂等的模拟渠道，同样的请求可能产生多条消息。"],
      [c.acquired_at,"进程 C 在发送前登记尝试",2,"先保存待核对状态，避免接管者把它当成一条从未发送的新消息。"],
      [inbox[1].received_at,"接收端已提交，C 意外退出",3,"回放可以查看模拟收件箱，但发送进程没有收到可用的确认。"],
      [d.acquired_at,"进程 D 接管，停止自动重发",3,"发送端无法证明送达。为避免重复打扰，保留 delivery_unknown 等待核对。代价是即便实际上未送达，也不会自动补发。"]
    ],result:"收件端有记录，发送端仍未知"
  },{
    name:"告警过时",question:"排队时报告已经补齐，还要发出缺报告警吗？",
    alert:cancelled, decisions:[repaired], workers:[e,f], inputs:[report,repair],
    steps:[
      [e.acquired_at,"进程 E 领取后中断，尚未发送",1,"模拟持有者停止工作，让领取资格自然过期。此时尚无发送尝试。"],
      [report.observed_at,"迟到的报告到达",0,"收到报告并不代表内容可信，暂时保留告警。"],
      [repair.observed_at,"核验补报的 "+repair.indexed+" 份文档",1,"核验记录对应同一个任务和分钟，下一位发送者可以据此判断。"],
      [f.acquired_at,"进程 F 复核，取消过时告警",2,"首次发送前已确认缺报问题解决，告警记为 superseded。保留原始判断和核验依据。已尝试发送的消息不会被这条规则取消。"]
    ],result:"问题已解决，取消首次发送"
  }
];
const icons = [
  "M4 3h11l5 5v13H4z M14 3v6h6M8 13h8M8 17h6",
  "M3 4h18v16H3z M3 12h5l2-5 4 10 2-5h5",
  "M4 5h16v5H4zM4 14h16v5H4zM7 7.5h1M7 16.5h1",
  "M3 6h18v13H3zM3 6l9 7 9-7"
];
let selected, step, timer;
function stop(){
  clearInterval(timer);
  timer = null;
}
function render(){
  const scenario = cases[selected], {alert,steps} = scenario;
  const [,title,stage,detail] = steps[step], done = step === steps.length-1;
  const receipts = inbox.filter(x=>x.alert_key===alert?.key);
  const metrics = alert ? [["发送尝试",alert.attempt_count],["模拟收件",receipts.length]]
    : [["上轮核验",verified.indexed],["本轮总数",healthy.indexed],["新增","+"+healthy.delta]];
  const nodes = alert ? ["同步任务","告警队列","发送进程","收件端"] : ["同步任务","迟到报告","档案核验","增量计算"];
  $("#flow").innerHTML = nodes.map((name,i)=>{
    const warning = (selected===0 || selected===2) && step===2 && i===2;
    return (i ? '<div class="line '+(i<=stage?'on':'')+'"></div>' : '')+
      '<div class="node '+(warning?'warn':i<=stage?'on':'')+'"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="'+icons[i]+'"/></svg>'+name+'</div>';
  }).join("");
  $("#label").textContent = done ? "最终结果 · "+(alert?.status ?? healthy.status) : "当前步骤";
  $("#result").textContent = done ? scenario.result : title;
  $("#numbers").innerHTML = done ? metrics.map(([k,v])=>'<small>'+k+'<b>'+v+'</b></small>').join("") : "";
  $("#why").textContent = detail;
  $("#progress").textContent = (step+1)+" / "+steps.length;
  $("#prev").disabled = !step;
  $("#next").disabled = done;
  $("#play").textContent = timer ? "Ⅱ　暂停" : done ? "▶　重新播放" : "▶　继续播放";
  document.querySelectorAll("li button").forEach((el,i)=>el.setAttribute("aria-current", i===step?"step":"false"));
}
function go(i){stop();step=i;render()}
function select(i){
  selected=i;
  const item=cases[i];
  document.querySelectorAll("nav button").forEach((el,j)=>el.setAttribute("aria-pressed",i===j));
  $("#question").textContent=item.question;
  $("details").open=false;
  $("pre").textContent=JSON.stringify({
    first_decisions:item.decisions,input_events:item.inputs,worker_takeovers:item.workers,
    outbox:item.alert,attempts:attempts.filter(x=>x.alert_key===item.alert?.key),
    simulated_receiver:inbox.filter(x=>x.alert_key===item.alert?.key)
  },null,2);
  $("ol").replaceChildren();
  item.steps.forEach(([t,label],j)=>{
    const entry=document.createElement("li"), btn=document.createElement("button");
    btn.innerHTML="<time>"+t.slice(11,19)+"</time>"+label;
    btn.onclick=()=>go(j);
    entry.append(btn);$("ol").append(entry);
  });
  go(item.steps.length-1);
}
cases.forEach(({name},i)=>{
  const btn=document.createElement("button");
  btn.textContent="0"+(i+1)+"　"+name;
  btn.onclick=()=>select(i);
  $("nav").append(btn);
});
$("#prev").onclick=()=>go(step-1);
$("#next").onclick=()=>go(step+1);
$("#play").onclick=()=>{
  if(timer){go(step);return}
  const last=cases[selected].steps.length-1;
  if(step===last) step=0;
  timer=setInterval(()=>{if(++step===last) stop();render()},2600);
  render();
};
select(0);

const {index, stress} = window.results;
$("#search").textContent = `索引 ${index.indexed} 份 Markdown 文档，搜索“幂等键”命中 ${index.matches.join("、")}。第一批 ${index.late_count} 份的报告被故意延迟，核验后取消过时告警，下一轮正确算出新增 ${index.delta} 份。`;
$("#index-log").textContent = JSON.stringify(index, null, 2);
$("#stress").textContent = `${stress.threads} 个线程，${stress.rounds} 轮共 ${stress.alerts} 条告警。${stress.repair} 条在发送前取消，其余 ${stress.receipts} 条各有一条模拟收件记录。每条告警都核对了状态、尝试次数和收件数。`;
for(const row of [
  ["收件后超时，支持去重",stress.retry,"重试后确认"],
  ["收件后超时，不支持去重",stress.unknown,"待核对"],
  ["领取后中断，已补齐",stress.repair,"取消告警"],
  ["领取后中断，仍缺报",stress.abandoned,"接管后发送"]
]){
  const tr=$("#experiments tbody").insertRow();
  for(const field of row) tr.insertCell().textContent=field;
}

function showTimeout(when){
  const before = when === "before";
  const rows = window.timeouts[when];
  $("#before").setAttribute("aria-pressed",before);
  $("#after").setAttribute("aria-pressed",!before);
  $("#fault").textContent = before ? "首次请求没有写入收件箱，发送端超时。" : "首次请求已写入收件箱，但回执丢失。";
  $("#matrix").replaceChildren();
  for(const [name,row] of [["直接重发",rows.blind],["停止重发",rows.stop],["同键去重重试",rows.deduplicate]]){
    const tr=$("#matrix").insertRow();
    for(const field of [name,row.attempts+" 次",row.receipts+" 条",row.final==="delivered"?"拿到回执":"待核对"]){
      tr.insertCell().textContent=field;
    }
    if(row.receipts!==1) tr.classList.add("risk");
  }
  $("#trade").textContent = before ? "停止重发会漏发。发送端保留待核对状态，实际收件数为零。" : "直接重发会重复。拿到第二次回执，也无法说明只送达过一次。";
  $("#timeout-log").textContent=JSON.stringify(rows,null,2);
}
$("#before").onclick=()=>showTimeout("before");
$("#after").onclick=()=>showTimeout("after");
showTimeout("after");
