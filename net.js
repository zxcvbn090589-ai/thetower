/* thetower — игра с друзьями без Claude.
   Телефоны обмениваются движениями через публичные MQTT-серверы по защищённому веб-соединению (wss),
   а не напрямую (WebRTC часто режется провайдерами). Игра подключается сразу к нескольким серверам:
   пока у двух игроков работает хотя бы один общий, они видят друг друга. */
(function(){
 const BROKERS=[['wss://broker.emqx.io:8084/mqtt'],['wss://public.cloud.shiftr.io:443',{username:'public',password:'public'}],['wss://broker.hivemq.com:8884/mqtt'],['wss://test.mosquitto.org:8081/mqtt']];
 const PFX='thetower/v1/';
 const rid=()=>Math.random().toString(36).slice(2,10)+Math.random().toString(36).slice(2,6);

 function NetRoom(name){
  this.base=PFX+String(name).replace(/[^a-z0-9-]/gi,'').toLowerCase();
  this.me=rid();this.seq=0;this.mine=null;this.list=new Map();this.cbs=new Set();this.cl=[];this.closed=false;this.dirty=false;this.lastPub=0;
 }
 NetRoom.prototype.start=function(){
  const self=this;
  return new Promise((res,rej)=>{
   let up=0,failed=0,done=false;
   const to=setTimeout(()=>{if(!done){done=true;self.leave();rej(new Error('no broker'))}},12000);
   BROKERS.forEach(([url,extra],i)=>{
    let c;try{c=mqtt.connect(url,Object.assign({clientId:'tt_'+self.me+'_'+i,clean:true,connectTimeout:9000,reconnectPeriod:3000,keepalive:30,
     will:{topic:self.base+'/'+self.me,payload:'',qos:0,retain:false}},extra||{}))}catch(e){failed++;return}
    self.cl.push(c);let first=true;
    c.on('connect',()=>{c.subscribe(self.base+'/+',{qos:0},err=>{if(err)return;self.pub(true);if(first){first=false;up++;if(!done){done=true;clearTimeout(to);res()}}})});
    c.on('message',(t,buf)=>self.onMsg(t,buf));
    c.on('error',()=>{});
   });
   if(failed===BROKERS.length){done=true;clearTimeout(to);rej(new Error('no mqtt'))}
  }).then(()=>{
   this.iv=setInterval(()=>{
    const now=Date.now();for(const[id,v]of this.list)if(now-v.t>7000){this.list.delete(id);this.dirty=true}
    if(this.mine&&now-this.lastPub>1000)this.pub(true);
    if(this.dirty){this.dirty=false;this.emit()}
   },90);
  });
 };
 NetRoom.prototype.onMsg=function(t,buf){
  const id=t.slice(t.lastIndexOf('/')+1);if(!id||id===this.me)return;
  if(!buf||!buf.length){if(this.list.delete(id))this.dirty=true;return}
  let m;try{m=JSON.parse(new TextDecoder().decode(buf))}catch(e){return}
  if(!m||typeof m.s!=='number'||!m.p||typeof m.p!=='object')return;
  const o=this.list.get(id);if(o&&m.s<=o.s&&m.s>o.s-1e5){o.t=Date.now();return}
  this.list.set(id,{p:m.p,s:m.s,t:Date.now()});this.dirty=true;
 };
 NetRoom.prototype.pub=function(force){
  if(!this.mine||this.closed)return;const now=Date.now();if(!force&&now-this.lastPub<110)return;this.lastPub=now;
  const msg=JSON.stringify({s:++this.seq,p:this.mine});
  for(const c of this.cl)if(c.connected){try{c.publish(this.base+'/'+this.me,msg,{qos:0,retain:false})}catch(e){}}
 };
 NetRoom.prototype.emit=function(){const ps=this.peers();for(const cb of this.cbs){try{cb({peers:ps})}catch(e){}}};
 NetRoom.prototype.peers=function(){const out=[];for(const[id,v]of this.list)out.push({peer:id,sameTab:false,kind:'viewer',presence:v.p});return out};
 NetRoom.prototype.status=function(){let n=0;for(const c of this.cl)if(c.connected)n++;return'связь: '+n+' из '+BROKERS.length+' серв. · версия '+(window.TT_VER||'')};
 NetRoom.prototype.presence=function(p){this.mine=p;this.pub(false);return Promise.resolve()};
 NetRoom.prototype.onPeers=function(cb){this.cbs.add(cb);return()=>this.cbs.delete(cb)};
 NetRoom.prototype.leave=function(){
  if(this.closed)return Promise.resolve();this.closed=true;clearInterval(this.iv);this.cbs.clear();
  for(const c of this.cl){try{if(c.connected)c.publish(this.base+'/'+this.me,'',{qos:0});c.end(false)}catch(e){}}
  return Promise.resolve();
 };

 const room={join:async name=>{if(!window.mqtt)throw new Error('no mqtt');const r=new NetRoom(name);await r.start();return r}};
 window.claude={use:async n=>n==='room'?room:null};
})();
