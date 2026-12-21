/* thetower — игра вдвоём без Claude: прямое соединение телефонов (WebRTC через PeerJS).
   Первый вошедший в комнату становится хостом и пересылает движения всем остальным.
   Если хост ушёл, его место занимает кто-то из оставшихся. */
(function(){
 const PFX='thetower-v1-';
 const OPTS=Object.assign({debug:0},window.PEER_OPTS||{});
 const rid=()=>Math.random().toString(36).slice(2,10);

 function NetRoom(name){
  this.hostId=PFX+name.replace(/[^a-z0-9-]/gi,'');
  this.me=rid();this.mine=null;this.list=new Map();this.cbs=new Set();
  this.peer=null;this.conns=new Map();this.host=null;this.isHost=false;this.closed=false;this.tick=0;
 }
 NetRoom.prototype.emit=function(){const ps=this.peers();for(const cb of this.cbs){try{cb({peers:ps})}catch(e){}}};
 NetRoom.prototype.peers=function(){const out=[];for(const[id,v]of this.list)if(id!==this.me)out.push({peer:id,sameTab:false,kind:'viewer',presence:v.p});return out};
 NetRoom.prototype.start=function(){
  const self=this;
  return new Promise((res,rej)=>{
   let done=false;const fin=(ok,e)=>{if(done)return;done=true;clearTimeout(to);ok?res():rej(e)};
   const to=setTimeout(()=>fin(false,new Error('timeout')),12000);
   const tryHost=()=>{
    const p=new Peer(self.hostId,OPTS);self.peer=p;
    p.on('open',()=>{self.becomeHost();fin(true)});
    p.on('error',e=>{
     if(e&&e.type==='unavailable-id'){p.destroy();tryClient()}
     else if(!done)fin(false,e);
     else if(e&&/network|server-error|socket/.test(e.type||''))self.recover();
    });
   };
   const tryClient=()=>{
    const p=new Peer(OPTS);self.peer=p;
    p.on('open',()=>{self.connectHost().then(()=>fin(true),e=>fin(false,e))});
    p.on('error',e=>{if(e&&e.type==='peer-unavailable'&&!done){p.destroy();setTimeout(tryHost,300+Math.random()*900)}else if(!done)fin(false,e);else self.recover()});
   };
   tryHost();
  });
 };
 NetRoom.prototype.becomeHost=function(){
  const self=this;this.isHost=true;this.host=null;
  this.peer.on('connection',c=>{
   c.on('open',()=>self.conns.set(c.peer,c));
   c.on('data',d=>{if(d&&d.t==='p'&&typeof d.id==='string'&&d.p&&typeof d.p==='object'){self.list.set(d.id,{p:d.p,t:Date.now(),c:c.peer})}});
   const drop=()=>{self.conns.delete(c.peer);for(const[id,v]of self.list)if(v.c===c.peer)self.list.delete(id);self.emit()};
   c.on('close',drop);c.on('error',drop);
  });
  this.peer.on('disconnected',()=>{if(!self.closed)try{self.peer.reconnect()}catch(e){}});
  clearInterval(this.iv);
  this.iv=setInterval(()=>{
   if(self.mine)self.list.set(self.me,{p:self.mine,t:Date.now(),c:''});
   const now=Date.now();for(const[id,v]of self.list)if(id!==self.me&&now-v.t>8000)self.list.delete(id);
   const arr=[];for(const[id,v]of self.list)arr.push({id,p:v.p});
   const msg={t:'all',list:arr};
   for(const c of self.conns.values()){try{if(c.open)c.send(msg)}catch(e){}}
   self.emit();
  },80);
 };
 NetRoom.prototype.connectHost=function(){
  const self=this;
  return new Promise((res,rej)=>{
   const c=self.peer.connect(self.hostId,{serialization:'json'});self.host=c;let ok=false;
   const t=setTimeout(()=>{if(!ok)rej(new Error('host timeout'))},9000);
   c.on('open',()=>{ok=true;clearTimeout(t);self.isHost=false;res();self.push()});
   c.on('data',d=>{if(!d||d.t!=='all'||!Array.isArray(d.list))return;self.list.clear();for(const e of d.list)if(e&&typeof e.id==='string'&&e.p&&typeof e.p==='object')self.list.set(e.id,{p:e.p,t:Date.now()});self.emit()});
   const lost=()=>{if(self.host!==c)return;self.host=null;if(ok)self.recover()};
   c.on('close',lost);c.on('error',lost);
  });
 };
 NetRoom.prototype.recover=function(){
  if(this.closed||this.recovering)return;this.recovering=true;const self=this;
  for(const[id]of this.list)if(id!==this.me)this.list.delete(id);this.emit();
  try{this.peer&&this.peer.destroy()}catch(e){}
  clearInterval(this.iv);this.conns.clear();
  setTimeout(()=>{self.start().then(()=>{self.recovering=false},()=>{self.recovering=false;setTimeout(()=>self.recover(),2000)})},200+Math.random()*1200);
 };
 NetRoom.prototype.push=function(){if(!this.isHost&&this.host&&this.host.open&&this.mine){try{this.host.send({t:'p',id:this.me,p:this.mine})}catch(e){}}};
 NetRoom.prototype.presence=function(p){this.mine=p;this.push();return Promise.resolve()};
 NetRoom.prototype.onPeers=function(cb){this.cbs.add(cb);return()=>this.cbs.delete(cb)};
 NetRoom.prototype.leave=function(){this.closed=true;clearInterval(this.iv);this.cbs.clear();try{this.peer&&this.peer.destroy()}catch(e){}return Promise.resolve()};

 const room={join:async name=>{if(!window.Peer)throw new Error('no peerjs');const r=new NetRoom(String(name));await r.start();return r}};
 window.claude={use:async n=>n==='room'?room:null};
})();
