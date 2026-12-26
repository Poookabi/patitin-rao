/* Shared rooms without Claude. Gives the page the same window.claude.use('db' / 'sample') it has inside Claude,
   but backed by our own database: one room per couple, reached only with this device's secret token. */
{
const U='https://room.patitin-rao.workers.dev',ID='our-room',DATA='our-room-data';
const load=k=>{try{return JSON.parse(localStorage.getItem(k))}catch{return null}},keep=(k,v)=>{try{v===null?localStorage.removeItem(k):localStorage.setItem(k,JSON.stringify(v));return true}catch{return false}};
const plain=v=>v!==null&&typeof v==='object'&&!Array.isArray(v);
const merge=(a,b)=>{if(!plain(a)||!plain(b))return b;const o={...a};for(const k of Object.keys(b))o[k]=Object.hasOwn(o,k)?merge(o[k],b[k]):b[k];return o};
async function rpc(f,a){let r;
  try{r=await fetch(U+'/rpc/'+f,{method:'POST',body:JSON.stringify(a)/* sent as plain text, so no extra permission request first */,signal:AbortSignal.timeout(15000)})}catch{throw Object.assign(new Error('offline'),{code:'offline'})}
  const b=await r.json().catch(()=>undefined);
  if(!r.ok||b===undefined)throw Object.assign(new Error('server'),{code:r.status===400&&b?.message||'offline'}); // only a clear "no" from our own service counts; anything else is tried again
  return b}
let me=load(ID),was=me&&load(DATA)||{},docs=was.docs||{},out=was.out||[],now={},v=0,live=false,busy=false,lastFull=0;const subs=[];
const apply=(m,o)=>{if(o.how==='delete')delete m[o.p];else m[o.p]=o.how==='merge'?merge(m[o.p],o.d):o.d};
const save=()=>keep(DATA,{docs,out}),fire=()=>{const m={...docs};for(const o of out)apply(m,o);const s=JSON.stringify(m)+live;if(s===fire.was)return;fire.was=s;now=m;subs.forEach(f=>f())};
now={...docs};for(const o of out)apply(now,o);

let pulling=null,again=false;
async function pull(full){
  if(!me)return;if(pulling){again=true;return pulling}
  if(!live||Date.now()-lastFull>432e5)full=true;
  pulling=(async()=>{try{const r=await rpc('pull',{token:me.token,since:full?0:v});
    if(full){docs={};lastFull=Date.now()}for(const x of r.docs)x.d===null?delete docs[x.p]:docs[x.p]=x.d;
    v=r.v;live=true;save();fire();if(r.topic!==me.topic){me.topic=r.topic;keep(ID,me);sock(true)}
  }catch(e){if(e.code==='signed_out')gone()}})();
  await pulling;pulling=null;if(again){again=false;return pull()}}
async function flush(){
  if(busy||!me)return;busy=true;let n=0;
  while(out.length){const o=out[0];
    let r;try{r=await rpc('push',{token:me.token,path:o.p,data:o.d??null,how:o.how,by:mine()});n++}
    catch(e){if(e.code==='offline'){setTimeout(flush,6000);break}
      if(e.code==='signed_out'){gone();break}
      out.shift();save();lastFull=0;window.ROOM.say?.(e.code==='too_big'||e.code==='full'?'ที่เก็บข้อมูลเต็มแล้ว':'บันทึกไม่สำเร็จ ลองอีกครั้ง');continue}
    out.shift();if(!(r?.v<=v))apply(docs,o);save()} // already pulled back, maybe with a newer change on top: leave that alone
  busy=false;fire();if(n||!lastFull)pull()}
const mine=()=>{try{return localStorage.getItem('our-me')||''}catch{return ''}}; // whose phone this is, so the other one hears who changed what
const put=(p,how,d)=>{out.push({p,how,d:d&&structuredClone(d)});save();fire();flush();return Promise.resolve()};
function gone(){me=null;keep(ID,null);keep(DATA,null);keep('our-read',null);try{sessionStorage.setItem('our-gone','1')}catch{}location.reload()}

/* a tiny live channel: it only ever says "something changed"; the data itself is fetched with the token */
let ws=null,beat=0,wait=1000,up=false;
function sock(fresh){
  if(!me||document.hidden)return;if(ws){if(!fresh&&ws.readyState<2)return;ws.onclose=null;ws.close()}
  clearInterval(beat);up=false;const s=ws=new WebSocket(U.replace('http','ws')+'/live/'+me.topic);let heard=Date.now();
  s.onopen=()=>{up=true;wait=1000;pull();beat=setInterval(()=>{if(Date.now()-heard>7e4)return s.close();if(s.readyState===1)s.send('ping')},25000)};
  s.onmessage=e=>{heard=Date.now();if(e.data!=='pong')pull()};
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

/* reading a roster photo: the room service's free AI does it, or each person asks their own AI and brings the answer back (see room-ui.js) */
const sample={limits:async()=>({images:{maxCount:5}}),json:(q,o)=>ROOM.own?ROOM.byHand(q,o):ROOM.auto(q,o)};
async function photo(q,images,signal){let b;
  const no=c=>{throw Object.assign(new Error(c),{code:c})};
  try{const r=await fetch(U+'/rpc/read',{method:'POST',body:JSON.stringify({token:me.token,q,images}),signal:AbortSignal.any?AbortSignal.any([signal,AbortSignal.timeout(180000)]):signal});b=JSON.parse(await r.text())}
  catch{no(signal.aborted?'cancelled':'offline')}
  if(b.error==='signed_out'){gone();no('cancelled')}
  return b.text??no(b.error||'ai_failed')}

const ua=navigator.userAgent,home=matchMedia('(display-mode:standalone)').matches||navigator.standalone===true;
const label=(/iPhone/.test(ua)?'iPhone':/iPad|Macintosh/.test(ua)&&navigator.maxTouchPoints>1?'iPad':/Android/.test(ua)?'Android':/Mac/.test(ua)?'Mac':/Windows/.test(ua)?'Windows':'เครื่อง')+(home?' (หน้าจอโฮม)':'');
const enter=async(f,a)=>{const r=await rpc(f,{...a,label});if(r.error)throw{code:r.error};if(!keep(ID,{token:r.token,topic:r.topic}))throw{code:'no_storage'};keep(DATA,null);return r};
window.ROOM={own:false,photo,on:()=>!!me,home,phone:/iPhone|iPad/.test(label),waiting:()=>out.length,
  create:start=>enter('create',{start}),join:code=>enter('join',{code}),
  ask:(f,a)=>rpc(f,{token:me.token,...a}),
  leave:async()=>{await rpc('unlink',{token:me.token});gone()},erase:async()=>{await rpc('erase',{token:me.token});gone()}};
window.claude={use:async n=>n==='sample'?sample:me&&n==='db'?(wake(),{doc,collection,joins:true}):null};
const h=location.hash.match(/^#join=([\w-]+)/);if(h){ROOM.code=h[1];history.replaceState(null,'',location.pathname+'#home')}
}
