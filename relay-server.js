// Stateful TCP relay. Publish behind HTTPS; shared secret is required.
const http = require('http');
const net = require('net');
const crypto = require('crypto');
const {createMuxServer}=require('./relay-mux-server');
const MAX_CHUNK = 2048, MAX_PENDING = 1024 * 1024;
// Requests remain small enough for the translator URL. Responses have no such
// URL limit: drain a full TLS flight instead of splitting it into 2 KiB RPCs.
const MAX_READ = 64 * 1024;
function mac(secret, text) { return crypto.createHmac('sha256', secret).update(text).digest('hex'); }
function equal(a, b) { const x=Buffer.from(a||''), y=Buffer.from(b||''); return x.length===y.length && crypto.timingSafeEqual(x,y); }
function createRelayServer({secret, idleMs = 120000} = {}) {
  if (!secret || secret.length < 32) throw new Error('RELAY_SECRET must contain at least 32 characters');
  const sessions = new Map();
  const mux=createMuxServer();
  async function drain(s,waitMs=500) {
    if(!s.size&&!s.ended)await new Promise(resolve=>{
      const events=['data','end','close','error'];
      const finish=()=>{clearTimeout(timer);for(const event of events)s.socket.removeListener(event,finish);resolve();};
      const timer=setTimeout(finish,waitMs);
      for(const event of events)s.socket.once(event,finish);
    });
    // Drain packets received in this event-loop turn together.
    if(s.size)await new Promise(resolve=>setImmediate(resolve));
    const parts=[];let remaining=MAX_READ;
    while(remaining&&s.chunks.length){
      const head=s.chunks[0],take=Math.min(head.length,remaining);
      parts.push(head.subarray(0,take));remaining-=take;s.size-=take;
      if(take===head.length)s.chunks.shift();else s.chunks[0]=head.subarray(take);
    }
    const data=Buffer.concat(parts);s.delivered+=data.length;
    if(s.size<MAX_PENDING/2)s.socket.resume();
    return {data:data.toString('base64url'),eof:s.ended&&!s.size,error:s.error};
  }
  function drop(id) { const s=sessions.get(id); if(s) {s.socket.destroy();sessions.delete(id);} }
  let lastSnapshot='';
  const timer=setInterval(()=>{
    for(const [id,s] of sessions)if(Date.now()-s.ts>idleMs)drop(id);
    if(sessions.size){
      const snapshot=JSON.stringify([...sessions].map(([id,s])=>({id:id.slice(0,8),host:s.host,received:s.received,written:s.written,delivered:s.delivered,buffered:s.size,readSeq:s.readSeq,writeSeq:s.writeSeq,exchangeSeq:s.exchangeSeq,ended:s.ended,error:s.error})));
      if(snapshot!==lastSnapshot){console.log('relay-counters '+snapshot);lastSnapshot=snapshot;}
    }
  },10000);
  timer.unref();
  const server=http.createServer(async(req,res)=>{
    let answer;
    try {
      const u=new URL(req.url,'http://relay');
      if(req.method==='GET'&&u.pathname==='/healthz'){res.writeHead(200,{'content-type':'text/plain','cache-control':'no-store'});return res.end('ok');}
      if(req.method!=='GET'||u.pathname!=='/rpc') {res.writeHead(404);return res.end('Not found');}
      const encoded=u.searchParams.get('q')||'', sig=u.searchParams.get('sig');
      if(encoded.length>32768||!equal(mac(secret,encoded),sig)) {res.writeHead(403);return res.end('Authentication failed');}
      const q=JSON.parse(Buffer.from(encoded,'base64url').toString());
      if(!Number.isFinite(q.time)||Math.abs(Date.now()-q.time)>60000||!/^[a-f0-9]{32}$/.test(q.id)) throw new Error('Invalid or expired request');
      if(q.op==='capabilities')answer={ok:true,mux:true};
      else if(q.op==='mux')answer=await mux.handle(q);
      else if(q.op==='status') {
        answer={ok:true,version:4,maxRead:MAX_READ,sessions:[...sessions].map(([id,s])=>({id,host:s.host,port:s.port,received:s.received,written:s.written,delivered:s.delivered,buffered:s.size,readSeq:s.readSeq,writeSeq:s.writeSeq,exchangeSeq:s.exchangeSeq,ended:s.ended,error:s.error,idleMs:Date.now()-s.ts}))};
      } else {
      let s=sessions.get(q.id);
      if(q.op==='open') {
        if(!s) {
          if(sessions.size>=64)throw new Error('Session limit reached');
          if(typeof q.host!=='string'||!q.host||!Number.isInteger(q.port)||q.port<1||q.port>65535)throw new Error('Invalid destination');
          const socket=net.connect({host:q.host,port:q.port});
          socket.setNoDelay(true);
          s={socket,host:q.host,port:q.port,received:0,written:0,delivered:0,ts:Date.now(),chunks:[],size:0,ended:false,error:null,writeSeq:0,readSeq:0,lastRead:null,exchangeSeq:0,lastExchange:null};
          sessions.set(q.id,s);
          socket.on('data',b=>{s.chunks.push(b);s.size+=b.length;s.received+=b.length;if(s.size>=MAX_PENDING)socket.pause();});
          socket.on('end',()=>s.ended=true);
          socket.on('close',()=>s.ended=true);
          socket.on('error',e=>{s.error=e.message;s.ended=true;});
          s.ready=new Promise((resolve,reject)=>{
            const timeout=setTimeout(()=>{socket.destroy();reject(new Error('TCP connection timeout'));},15000);
            socket.once('connect',()=>{clearTimeout(timeout);resolve();});
            socket.once('error',e=>{clearTimeout(timeout);reject(e);});
          });
        }
        s.ts=Date.now();await s.ready;answer={ok:true,exchange:true,longPollMs:15000};
      } else {
        if(!s&&q.op==='close'){answer={ok:true};}
        else {
        if(!s)throw new Error('Session expired');
        s.ts=Date.now();
        if(q.op==='exchange') {
          if(q.seq===s.exchangeSeq-1&&s.lastExchange)answer=await s.lastExchange;
          else {
            if(!Number.isInteger(q.seq)||q.seq!==s.exchangeSeq)throw new Error('Exchange sequence mismatch');
            const outgoing=Buffer.from(q.data||'','base64url');
            if(outgoing.length>MAX_CHUNK)throw new Error('Chunk too large');
            s.exchangeSeq++;
            s.lastExchange=(async()=>{
              if(outgoing.length){
                if(s.ended)throw new Error(s.error||'TCP connection closed');
                await new Promise((resolve,reject)=>s.socket.write(outgoing,e=>e?reject(e):resolve()));
                s.written+=outgoing.length;
              }
              const waitMs=Number.isInteger(q.waitMs)?Math.min(15000,Math.max(0,q.waitMs)):500;
              return {ok:true,seq:q.seq,...await drain(s,waitMs)};
            })();
            answer=await s.lastExchange;
          }
        } else if(q.op==='write') {
          if(q.seq===s.writeSeq-1&&s.lastWrite){await s.lastWrite;answer={ok:true,seq:q.seq};}
          else {
            if(q.seq!==s.writeSeq)throw new Error('Write sequence mismatch');
            const data=Buffer.from(q.data||'','base64url');
            if(data.length>MAX_CHUNK)throw new Error('Chunk too large');
            if(s.ended)throw new Error(s.error||'TCP connection closed');
            s.lastWrite=new Promise((resolve,reject)=>s.socket.write(data,e=>{if(e)reject(e);else{s.written+=data.length;resolve();}}));
            s.writeSeq++;
            await s.lastWrite;answer={ok:true,seq:q.seq};
          }
        } else if(q.op==='read') {
          if(q.seq===s.readSeq-1&&s.lastRead)answer=await s.lastRead;
          else {
            if(q.seq!==s.readSeq)throw new Error('Read sequence mismatch');
            s.readSeq++;
            s.lastRead=drain(s).then(result=>({ok:true,seq:q.seq,...result}));
            answer=await s.lastRead;
          }
        } else if(q.op==='end') {s.socket.end();answer={ok:true};}
        else if(q.op==='close') {drop(q.id);answer={ok:true};}
        else throw new Error('Unknown operation');
        }
      }
      }
    } catch(e) {answer={ok:false,error:e.message};}
    const data=Buffer.from(JSON.stringify(answer)).toString('base64url');
    res.writeHead(200,{'content-type':'text/html; charset=utf-8','cache-control':'no-store, private'});
    res.end('<!doctype html><html><body><pre id="wl-rpc" translate="no">'+data+'.'+mac(secret,data)+'</pre></body></html>');
  });
  server.on('close',()=>{mux.close();clearInterval(timer);for(const id of sessions.keys())drop(id);});
  return server;
}
if(require.main===module) {
  const server=createRelayServer({secret:process.env.RELAY_SECRET});
  server.listen(Number(process.env.RELAY_PORT||process.env.PORT||9090),process.env.RELAY_BIND||'127.0.0.1',()=>console.log('TCP relay listening; expose /rpc through public HTTPS'));
}
module.exports={createRelayServer,mac,equal,MAX_CHUNK,MAX_READ};