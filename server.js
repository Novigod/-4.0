const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const page=path.join(__dirname,'public','index.html');
const srv=http.createServer((q,r)=>{fs.readFile(page,(e,d)=>{r.writeHead(e?500:200,{'Content-Type':'text/html; charset=utf-8'});r.end(d||'error')})});
const wss=new WebSocketServer({server:srv,path:'/ws',maxPayload:8192});
const rooms=new Map();let n=0;
function bc(name){const m=rooms.get(name);if(!m)return;const p=[...m].map(([id,c])=>({peer:id,presence:c.p}));const s=JSON.stringify({t:'peers',p});for(const c of m.values())if(c.ws.readyState==1)c.ws.send(s)}
wss.on('connection',(ws,req)=>{
  const name=new URL(req.url,'http://x').searchParams.get('room')||'';
  if(!/^[a-z0-9_.-]{1,48}$/.test(name)){ws.close();return}
  let m=rooms.get(name);if(!m){m=new Map();rooms.set(name,m)}
  if(m.size>=4){ws.close();return}
  const id='p'+(++n);m.set(id,{ws,p:{}});ws.isAlive=true;ws.on('pong',()=>ws.isAlive=true);
  ws.send(JSON.stringify({t:'hello',id}));bc(name);
  ws.on('message',d=>{try{const j=JSON.parse(d);if(j.t=='p'&&j.p&&typeof j.p=='object'){m.get(id).p=j.p;bc(name)}}catch(e){}});
  ws.on('close',()=>{m.delete(id);if(!m.size)rooms.delete(name);else bc(name)});
});
setInterval(()=>{for(const ws of wss.clients){if(!ws.isAlive){ws.terminate();continue}ws.isAlive=false;ws.ping()}},30000);
srv.listen(process.env.PORT||3000,()=>console.log('ВМЕСТЕ запущена'));
