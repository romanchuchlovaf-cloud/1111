const net=require('net');
const MAX_READ=64*1024,WINDOW=64*1024,MAX_PENDING=1024*1024;
const validId=id=>typeof id==='string'&&/^[a-f0-9]{32}$/.test(id);
function createMuxServer(){
 const owners=new Map();let total=0;
 function drop(owner,id){const s=owner.channels.get(id);if(s){owner.channels.delete(id);total--;s.socket.destroy();owner.wake?.();}}
 function dispose(owner){owner.closed=true;for(const id of [...owner.channels.keys()])drop(owner,id);owner.wake?.();}
 const timer=setInterval(()=>{for(const [id,o] of owners)if(Date.now()-o.time>300000){dispose(o);owners.delete(id);}},10000);timer.unref();
 function ownerFor(id){
  let o=owners.get(id);if(!o){if(owners.size>=16)throw new Error('Client limit reached');o={channels:new Map(),sendSeq:0,pollSeq:0,lastSend:null,lastPoll:null,time:Date.now(),wake:null};owners.set(id,o);}o.time=Date.now();return o;
 }
 async function handle(q){
  if(q.kind==='close'){const existing=owners.get(q.id);if(existing){dispose(existing);owners.delete(q.id);}return {ok:true};}
  const o=ownerFor(q.id);if(!Number.isInteger(q.seq)||q.seq<0)throw new Error('Invalid multiplex sequence');
  if(q.kind==='send'){
   if(q.seq===o.sendSeq-1&&o.lastSend)return o.lastSend;
   if(q.seq!==o.sendSeq)throw new Error('Multiplex write sequence mismatch');
   if(!Array.isArray(q.items)||q.items.length>64)throw new Error('Invalid multiplex batch');
   o.sendSeq++;
   o.lastSend=Promise.resolve().then(async()=>{const results=q.items.map(item=>{
    try{
     if(!validId(item.id))throw new Error('Invalid channel id');let s=o.channels.get(item.id);
     if(item.op==='c'){drop(o,item.id);return {id:item.id,ok:true};}
     if(item.op==='o'){
      if(s)return {id:item.id,ok:true};
      if(total>=64)throw new Error('Session limit reached');
      if(typeof item.host!=='string'||!item.host||!Number.isInteger(item.port)||item.port<1||item.port>65535)throw new Error('Invalid destination');
      const socket=net.connect({host:item.host,port:item.port});socket.setNoDelay(true);
      s={socket,chunks:[],size:0,credit:WINDOW,ended:false,error:null,opened:false,notified:false,ackPending:!!q.openAck};o.channels.set(item.id,s);total++;
      const timeout=setTimeout(()=>socket.destroy(new Error('TCP connect timeout')),15000);
      socket.on('connect',()=>{clearTimeout(timeout);s.opened=true;if(!s.ackPending)o.wake?.();});
      socket.on('data',data=>{s.chunks.push(data);s.size+=data.length;if(s.size>=MAX_PENDING)socket.pause();o.wake?.();});
      socket.on('end',()=>{s.ended=true;o.wake?.();});
      socket.on('error',e=>{s.error=e.message;s.ended=true;o.wake?.();});
      socket.on('close',()=>{clearTimeout(timeout);s.ended=true;o.wake?.();});
     }else{
      if(!s&&item.op==='r')return {id:item.id,ok:true};
      if(!s)throw new Error('Session expired');
      if(item.op==='w'){
       const data=Buffer.from(item.data||'','base64url');if(data.length>1536)throw new Error('Chunk too large');
       if(s.ended)throw new Error(s.error||'TCP connection closed');s.socket.write(data);
      }else if(item.op==='e')s.socket.end();
      else if(item.op==='r'){
       if(!Number.isInteger(item.n)||item.n<1||item.n>WINDOW)throw new Error('Invalid receive credit');
       s.credit=Math.min(WINDOW*2,s.credit+item.n);o.wake?.();
      }else throw new Error('Unknown channel operation');
     }
     return {id:item.id,ok:true};
    }catch(e){return {id:item.id,ok:false,error:e.message};}
   });
   if(q.openAck&&q.items.some(x=>x.op==='o')){
    await new Promise(resolve=>setTimeout(resolve,20));
    for(let i=0;i<q.items.length;i++)if(q.items[i].op==='o'){
     const s=o.channels.get(q.items[i].id);if(!s)continue;s.ackPending=false;
     if(s.opened){results[i].opened=true;s.notified=true;}
     if(s.size||s.ended||!s.opened)o.wake?.();
    }
   }
   return {ok:true,results};});
   return o.lastSend;
  }
  if(q.kind!=='poll')throw new Error('Unknown multiplex operation');
  if(q.seq===o.pollSeq-1&&o.lastPoll)return o.lastPoll;
  if(q.seq!==o.pollSeq)throw new Error('Multiplex read sequence mismatch');o.pollSeq++;
  o.lastPoll=new Promise(resolve=>{
   let timer,finished=false;
   const collect=()=>{
    if(finished)return;const events=[];let remaining=MAX_READ;
    for(const [id,s] of [...o.channels]){
     if(s.ackPending)continue;
     let event={id},notify=false;
     if(s.opened){event.opened=true;if(!s.notified){s.notified=true;notify=true;}}
     const parts=[];let count=0,limit=Math.min(remaining,s.credit,MAX_READ);
     while(limit&&s.chunks.length){const head=s.chunks[0],n=Math.min(head.length,limit);parts.push(head.subarray(0,n));count+=n;limit-=n;s.size-=n;if(n===head.length)s.chunks.shift();else s.chunks[0]=head.subarray(n);}
     if(count){s.credit-=count;remaining-=count;event.data=Buffer.concat(parts).toString('base64url');notify=true;if(s.size<MAX_PENDING/2)s.socket.resume();}
     if(s.ended&&!s.size){event.eof=true;event.error=s.error;notify=true;drop(o,id);}
     if(notify)events.push(event);if(count&&o.channels.has(id)){o.channels.delete(id);o.channels.set(id,s);}
    }
    if(events.length||o.closed){finished=true;clearTimeout(timer);if(o.wake===wake)o.wake=null;resolve({ok:true,events});}
   };
   // Schedule notifications to avoid re-entering collection while dropping a channel.
   const wake=()=>queueMicrotask(collect);o.wake=wake;
   timer=setTimeout(()=>{if(finished)return;finished=true;if(o.wake===wake)o.wake=null;resolve({ok:true,events:[]});},15000);
   collect();
   // A completed collection must release the wake callback too.
   if(finished&&o.wake===wake)o.wake=null;
  });
  return o.lastPoll;
 }
 return {handle,close(){clearInterval(timer);for(const o of owners.values())dispose(o);owners.clear();}};
}
module.exports={createMuxServer};