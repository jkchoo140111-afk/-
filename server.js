// 히어로 핑퐁 서버: 게임 페이지를 보여주고, 방 목록을 관리하고, 방장의 화면을 상대와 관전자에게 전달
const http=require('http'),fs=require('fs'),path=require('path');
const {WebSocketServer,WebSocket}=require('ws');
const page=fs.readFileSync(path.join(__dirname,'index.html'));
const server=http.createServer((q,r)=>{r.writeHead(200,{'content-type':'text/html; charset=utf-8'});r.end(page)});
const wss=new WebSocketServer({server,maxPayload:64*1024});
const rooms=new Map();let nextId=1;
const send=(ws,o)=>{if(ws&&ws.readyState===WebSocket.OPEN)ws.send(JSON.stringify(o))};
const list=()=>({t:'rooms',rooms:[...rooms.values()].map(r=>({id:r.id,host:r.host.nick,guest:r.guest&&r.guest.nick,score:r.score,watchers:r.watchers.size}))});
const broadcast=()=>{const l=list();wss.clients.forEach(c=>{if(!c.room)send(c,l)})};
const clean=n=>String(n||'').trim().slice(0,10)||'히어로';
function leave(ws){
  const r=ws.room;if(!r)return;ws.room=null;
  if(r.host===ws){
    rooms.delete(r.id);
    for(const c of [r.guest,...r.watchers])if(c){c.room=null;send(c,{t:'closed',why:'방장이 나갔어'})}
  }else if(r.guest===ws){
    r.guest=null;r.score=[0,0];send(r.host,{t:'gone'});
    for(const c of r.watchers){c.room=null;send(c,{t:'closed',why:'경기가 끝났어'})}
    r.watchers.clear();
  }else r.watchers.delete(ws);
  broadcast();send(ws,list());
}
wss.on('connection',ws=>{
  ws.alive=true;ws.on('pong',()=>ws.alive=true);ws.on('error',()=>{});
  send(ws,list());
  ws.on('message',buf=>{
    let d;try{d=JSON.parse(buf)}catch(e){return}
    if(!d)return;
    const r=ws.room;
    if(d.t==='leave')return leave(ws);
    if(!r){
      if(d.t==='create'){
        if(rooms.size>=50)return send(ws,{t:'closed',why:'방이 너무 많아'});
        ws.nick=clean(d.nick);ws.room={id:nextId++,host:ws,guest:null,watchers:new Set(),score:[0,0]};
        rooms.set(ws.room.id,ws.room);send(ws,{t:'made'});broadcast();
      }else if(d.t==='join'||d.t==='watch'){
        const room=rooms.get(d.room);
        if(!room)return send(ws,{t:'closed',why:'그 방은 없어졌어'});
        if(d.t==='join'){
          if(room.guest)return send(ws,{t:'closed',why:'벌써 싸우는 중이야. 관전해!'});
          ws.nick=clean(d.nick);ws.room=room;room.guest=ws;send(ws,{t:'joined'});
          send(room.host,{t:'hello',hero:d.hero|0,nick:ws.nick});
        }else{ws.room=room;room.watchers.add(ws);send(ws,{t:'watching'})}
        broadcast();
      }
      return;
    }
    if(r.host===ws){
      if(d.t!=='s')return;
      const out=buf.toString();
      for(const c of [r.guest,...r.watchers])if(c&&c.readyState===WebSocket.OPEN&&c.bufferedAmount<200000)c.send(out);
      if(Array.isArray(d.score)&&String(d.score)!==String(r.score)){r.score=d.score.slice(0,2).map(Number);broadcast()}
    }else if(r.guest===ws&&['move','skill','again','quiz'].includes(d.t))send(r.host,d);
  });
  ws.on('close',()=>leave(ws));
});
setInterval(()=>wss.clients.forEach(c=>{if(!c.alive)return c.terminate();c.alive=false;c.ping()}),25000);
server.listen(process.env.PORT||3000,'0.0.0.0',()=>console.log('히어로 핑퐁 서버 시작'));
