/* Only shows notifications and opens the app from them. It keeps no copy of the app, so updates always come straight from the site. */
addEventListener('install',()=>skipWaiting());
addEventListener('activate',e=>e.waitUntil(clients.claim()));
addEventListener('push',e=>{let m={};try{m=e.data.json()}catch{}
  e.waitUntil(registration.showNotification(m.title||'ปฏิทินของเรา',{body:m.body||'มีอะไรใหม่ในปฏิทิน',tag:m.tag||'new',renotify:true,lang:'th',icon:'app-192.png',data:{go:/^[a-z]+$/.test(m.go||'')?m.go:'home'}}))});
addEventListener('notificationclick',e=>{e.notification.close();const go=e.notification.data?.go||'home';
  e.waitUntil(clients.matchAll({type:'window',includeUncontrolled:true}).then(async l=>{
    const c=l.find(c=>c.url.startsWith(registration.scope));if(!c)return clients.openWindow('./#'+go);
    try{await c.focus()}catch{}c.postMessage({go})}))});
