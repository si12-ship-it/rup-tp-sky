// 실행: npm install && npm start  →  http://localhost:3000
const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const page=path.join(__dirname,'public','index.html');
const server=http.createServer((req,res)=>{
  res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});
  fs.createReadStream(page).pipe(res);
});
const wss=new WebSocketServer({server,maxPayload:64*1024}),rooms=new Map();
const send=(ws,o)=>ws&&ws.readyState===1&&ws.send(JSON.stringify(o));
wss.on('connection',ws=>{
  ws.alive=true;ws.on('pong',()=>ws.alive=true);ws.on('error',()=>{});
  ws.on('message',data=>{
    let m;try{m=JSON.parse(data)}catch{return}
    if(!m)return;
    if(m.t==='host'&&!ws.code){
      let code;do code=String(1000+Math.random()*9000|0);while(rooms.has(code));
      ws.code=code;rooms.set(code,[ws]);send(ws,{t:'room',code});
    }else if(m.t==='join'&&!ws.code){
      const r=rooms.get(String(m.code));
      if(!r||r.length>1)return send(ws,{t:'err',msg:'없는 방이거나 이미 가득 찼어요'});
      ws.code=String(m.code);r.push(ws);r.forEach((c,me)=>send(c,{t:'ready',me}));
    }else for(const c of rooms.get(ws.code)||[])if(c!==ws)send(c,m);
  });
  ws.on('close',()=>{
    const r=rooms.get(ws.code);if(!r)return;
    rooms.delete(ws.code);r.forEach(c=>c!==ws&&c.close());
  });
});
setInterval(()=>wss.clients.forEach(ws=>{if(!ws.alive)return ws.terminate();ws.alive=false;ws.ping()}),30000);
server.listen(process.env.PORT||3000,()=>console.log('http://localhost:'+(process.env.PORT||3000)));
