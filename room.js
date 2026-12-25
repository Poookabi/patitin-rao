/* Shared rooms without Claude. Gives the page the same window.claude.use('db' / 'sample') it has inside Claude,
   but backed by our own database: one room per couple, reached only with this device's secret token. */
{
const U='https://hfqubkngzwwutuueyutn.supabase.co',K='sb_publishable_nHGWKpGdKtusVMam9GyjHg_BLMdfZ-S',ID='our-room',DATA='our-room-data';
const load=k=>{try{return JSON.parse(localStorage.getItem(k))}catch{return null}},keep=(k,v)=>{try{v===null?localStorage.removeItem(k):localStorage.setItem(k,JSON.stringify(v));return true}catch{return false}};
const plain=v=>v!==null&&typeof v==='object'&&!Array.isArray(v);
const merge=(a,b)=>{if(!plain(a)||!plain(b))return b;const o={...a};for(const k of Object.keys(b))o[k]=Object.hasOwn(o,k)?merge(o[k],b[k]):b[k];return o};
async function rpc(f,a){let r;
  try{r=await fetch(U+'/rest/v1/rpc/'+f,{method:'POST',headers:{apikey:K,'Content-Type':'application/json'},body:JSON.stringify(a),signal:AbortSignal.timeout(15000)})}catch{throw Object.assign(new Error('offline'),{code:'offline'})}
  const b=r.status===204?null:await r.json().catch(()=>null);
  if(!r.ok)throw Object.assign(new Error(b?.message||'server'),{code:r.status>=500||r.status===429?'offline':b?.message||'server'});
  return b}
let me=load(ID),was=me&&load(DATA)||{},docs=was.docs||{},out=was.out||[],now={},v=0,live=false,busy=false,lastFull=0;const subs=[];
const apply=(m,o)=>{if(o.how==='delete')delete m[o.p];else m[o.p]=o.how==='merge'?merge(m[o.p],o.d):o.d};
const save=()=>keep(DATA,{docs,out}),fire=()=>{const m={...docs};for(const o of out)apply(m,o);const s=JSON.stringify(m)+live;if(s===fire.was)return;fire.was=s;now=m;subs.forEach(f=>f())};
now={...docs};for(const o of out)apply(now,o);

let pulling=null,again=false;
async function pull(full){
  if(!me)return;if(pulling){again=true;return pulling}
  if(!live||Date.now()-lastFull>432e5)full=true;
  pulling=(async()=>{try{const r=await rpc('cal_pull',{token:me.token,since:full?0:v});
    if(full){docs={};lastFull=Date.now()}for(const x of r.docs)x.d===null?delete docs[x.p]:docs[x.p]=x.d;
    v=r.v;live=true;save();fire();if(r.topic!==me.topic){me.topic=r.topic;keep(ID,me);sock(true)}
  }catch(e){if(e.code==='signed_out')gone()}})();
  await pulling;pulling=null;if(again){again=false;return pull()}}
async function flush(){
  if(busy||!me)return;busy=true;let n=0;
  while(out.length){const o=out[0];
    let r;try{r=await rpc('cal_push',{token:me.token,path:o.p,data:o.d??null,how:o.how});n++}
    catch(e){if(e.code==='offline'){setTimeout(flush,6000);break}
      if(e.code==='signed_out'){gone();break}
      out.shift();save();lastFull=0;window.ROOM.say?.(e.code==='too_big'||e.code==='full'?'ที่เก็บข้อมูลเต็มแล้ว':'บันทึกไม่สำเร็จ ลองอีกครั้ง');continue}
    out.shift();if(!(r?.v<=v))apply(docs,o);save()} // already pulled back, maybe with a newer change on top: leave that alone
  busy=false;fire();if(n||!lastFull)pull()}
const put=(p,how,d)=>{out.push({p,how,d:d&&structuredClone(d)});save();fire();flush();return Promise.resolve()};
function gone(){me=null;keep(ID,null);keep(DATA,null);try{sessionStorage.setItem('our-gone','1')}catch{}location.reload()}

/* a tiny live channel: it only ever says "something changed"; the data itself is fetched with the token */
let ws=null,beat=0,ref=0,wait=1000,up=false;
function sock(fresh){
  if(!me||document.hidden)return;if(ws){if(!fresh&&ws.readyState<2)return;ws.onclose=null;ws.close()}
  clearInterval(beat);up=false;const topic='realtime:cal-'+me.topic,s=ws=new WebSocket(U.replace('http','ws')+'/realtime/v1/websocket?apikey='+K+'&vsn=1.0.0'),send=(t,e,p)=>s.readyState===1&&s.send(JSON.stringify({topic:t,event:e,payload:p,ref:String(++ref)}));
  s.onopen=()=>{send(topic,'phx_join',{config:{broadcast:{self:false,ack:false},presence:{key:''},private:false}});beat=setInterval(()=>send('phoenix','heartbeat',{}),25000)};
  s.onmessage=e=>{let m;try{m=JSON.parse(e.data)}catch{return}if(m.topic!==topic)return;if(m.event==='broadcast')pull();else if(m.event==='phx_reply'&&m.payload?.status==='ok'&&!up){up=true;wait=1000;pull()}};
  s.onclose=()=>{clearInterval(beat);up=false;if(ws===s){ws=null;setTimeout(sock,wait);wait=Math.min(wait*2,60000)}}}
const wake=()=>{if(document.hidden||!me)return;pull();flush();sock()};
document.addEventListener('visibilitychange',wake);addEventListener('online',wake);addEventListener('pageshow',e=>e.persisted&&wake());
let ticks=0;setInterval(()=>{if(!document.hidden&&(++ticks%4===0||!up))pull()},15000);

const part=()=>!live&&!docs['couple/main'];
const snap=(id,x)=>({id,exists:x!==undefined,data:()=>x===undefined?undefined:Object.freeze(structuredClone(x)),metadata:{fromCache:part()}});
const on=g=>{subs.push(g);setTimeout(g,0);return ()=>subs.splice(subs.indexOf(g),1)};
const doc=p=>({set:d=>put(p,'set',d),update:d=>put(p,'merge',d),delete:()=>put(p,'delete'),onSnapshot:f=>on(()=>f(snap(p.split('/')[1],now[p])))});
const collection=(c,ob,lim)=>({orderBy:(k,d)=>collection(c,[k,d],lim),limit:n=>collection(c,ob,n),onSnapshot:f=>on(()=>{
  let l=Object.keys(now).filter(k=>k.startsWith(c+'/')).map(k=>snap(k.split('/')[1],now[k]));
  if(ob)l.sort((a,b)=>(a.data()[ob[0]]-b.data()[ob[0]])*(ob[1]==='desc'?-1:1));if(lim)l=l.slice(0,lim);f({docs:l,size:l.length,metadata:{fromCache:part()}})})});

/* reading a roster photo: each person asks their own AI; the page hands them the request and takes the answer back (see room-ui.js) */
const sample={limits:async()=>({images:{maxCount:1}}),json:(q,o)=>ROOM.byHand(q,o)};

const ua=navigator.userAgent,home=matchMedia('(display-mode:standalone)').matches||navigator.standalone===true;
const label=(/iPhone/.test(ua)?'iPhone':/iPad|Macintosh/.test(ua)&&navigator.maxTouchPoints>1?'iPad':/Android/.test(ua)?'Android':/Mac/.test(ua)?'Mac':/Windows/.test(ua)?'Windows':'เครื่อง')+(home?' (หน้าจอโฮม)':'');
const enter=async(f,a)=>{const r=await rpc(f,{...a,label});if(r.error)throw{code:r.error};if(!keep(ID,{token:r.token,topic:r.topic}))throw{code:'no_storage'};keep(DATA,null);return r};
window.ROOM={on:()=>!!me,home,phone:/iPhone|iPad/.test(label),waiting:()=>out.length,
  create:start=>enter('cal_create',{start}),join:code=>enter('cal_join',{code}),
  ask:(f,a)=>rpc('cal_'+f,{token:me.token,...a}),
  leave:async()=>{await rpc('cal_unlink',{token:me.token});gone()},erase:async()=>{await rpc('cal_erase',{token:me.token});gone()}};
window.claude={use:async n=>n==='sample'?sample:me&&n==='db'?(wake(),{doc,collection,joins:true}):null};
const h=location.hash.match(/^#join=([\w-]+)/);if(h){ROOM.code=h[1];history.replaceState(null,'','#home')}
}
