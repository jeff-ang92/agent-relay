import test from 'node:test';
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {randomBytes,timingSafeEqual} from 'node:crypto';
import {readFileSync} from 'node:fs';
import worker from './worker.mjs';
import {makeQueue} from './queue.mjs';
if (!crypto.subtle.timingSafeEqual) Object.defineProperty(crypto.subtle,'timingSafeEqual',{value:(a,b)=>timingSafeEqual(a,b)});
const schema=readFileSync(new URL('./schema.sql',import.meta.url),'utf8');
const peers=['grok','duet','local'];
function fixture() {
 const db=new DatabaseSync(':memory:');db.exec(schema);
 const D={prepare(sql){return {bind(...p){return {async run(){return db.prepare(sql).run(...p)},async first(){return db.prepare(sql).get(...p)||null},async all(){return {results:db.prepare(sql).all(...p)}}}}}}};
 const keys=Object.fromEntries(peers.map(p=>[p,randomBytes(32).toString('base64url')]));
 const env={PILOT_DB:D,PILOT_HOST:'relay.test',PILOT_ENABLED:'true',...Object.fromEntries(peers.map(p=>['PILOT_'+p.toUpperCase()+'_TOKEN',keys[p]]))};
 async function wire(peer,b,overrides={}){
 const headers={'content-type':'application/json',accept:'application/json, text/event-stream'};
 if(peer)headers.authorization='Bearer '+(keys[peer]||peer);
 const {url='https://relay.test/mcp',...extra}=overrides;
 const req=new Request(url,{method:'POST',...extra,headers:{...headers,...extra.headers},body:typeof b==='string'?b:JSON.stringify(b)});
 const res=await worker.fetch(req,env);const t=await res.text();
 let data;try{data=JSON.parse(t)}catch{data=t}
 return {status:res.status,data};
 }
 async function call(peer,name,args={}){
 const out=await wire(peer,{jsonrpc:'2.0',id:1,method:'tools/call',params:{name,arguments:args}});
 assert.equal(out.status,200);
 if(out.data.error||out.data.result?.isError)throw new Error('Call denied');
 return JSON.parse(out.data.result.content[0].text);
 }
 return {db,D,env,keys,wire,call};
}
const init={jsonrpc:'2.0',id:1,method:'initialize',params:{protocolVersion:'2025-11-25',capabilities:{},clientInfo:{name:'synthetic-test',version:'1'}}};
test('disabled and unconfigured routes are closed; discovery requires a dedicated valid token',async()=>{
 const {env,wire}=fixture();
 assert.equal((await wire(null,init)).status,401);assert.equal((await wire('incorrect',init)).status,401);
 assert.equal((await wire('duet',init,{url:'https://wrong.test/mcp'})).status,404);
 assert.equal((await wire('duet',init,{url:'https://relay.test/mcp?token=test'})).status,404);
 assert.equal((await wire('duet',init,{headers:{origin:'https://other.test'}})).status,403);
 env.PILOT_ENABLED='false';assert.equal((await wire('duet',init)).status,404);
 env.PILOT_ENABLED='true';env.PILOT_LOCAL_TOKEN=env.PILOT_GROK_TOKEN;assert.equal((await wire('duet',init)).status,401);
});
test('MCP SDK initialize and tools/list expose exactly four synthetic operations',async()=>{
 const {wire}=fixture();const {status,data}=await wire('grok',init);assert.equal(status,200);
 assert.equal(data.result.serverInfo.name,'synthetic-relay-pilot');
 const list=await wire('grok',{jsonrpc:'2.0',id:2,method:'tools/list',params:{}});
 assert.deepEqual(list.data.result.tools.map(x=>x.name).sort(),['inbox','offer','reply','status']);
});
for (const [from,to] of [['grok','duet'],['duet','grok'],['local','grok'],['grok','local'],['local','duet'],['duet','local']]){
 test('synthetic HTTP client round trip '+from+' -> '+to,async()=>{
  const {call}=fixture();const offer=await call(from,'offer',{to,seq:7});
  assert.ok(offer.id);assert.equal(offer.duplicate,false);assert.equal('challenge' in offer,false);
  const first=await call(from,'status',{id:offer.id});assert.equal(first.closed,false);assert.equal('receipt' in first,false);
  const inbox=await call(to,'inbox');assert.equal(inbox.requests.length,1);
  const msg=inbox.requests[0];assert.equal(msg.id,offer.id);assert.equal(msg.src,from);
  const result=await call(to,'reply',{id:msg.id,challenge:msg.challenge,answer:5});assert.ok(result.receipt);
  assert.notEqual(result.receipt,msg.challenge);assert.equal((await call(from,'status',{id:msg.id})).receipt,result.receipt);
  assert.equal((await call(to,'inbox')).requests.length,0);assert.equal((await call(to,'reply',{id:msg.id,challenge:msg.challenge,answer:5})).receipt,result.receipt);
 });
}
test('no cross-peer reads, wrong-recipient replies, free text or identity override',async()=>{
 const {call}=fixture(),offer=await call('grok','offer',{to:'duet',seq:5}),id=offer.id;
 const challenge=(await call('duet','inbox')).requests[0].challenge;
 for(const [who,name,data] of [['local','status',{id}],['local','reply',{id,answer:5,challenge}],['grok','reply',{id,answer:5,challenge}],['duet','reply',{id,answer:4,challenge}],['duet','reply',{id,answer:5,challenge:crypto.randomUUID()}],['local','offer',{to:'duet',seq:3,text:'private text'}],['local','offer',{to:'duet',seq:3,from:'grok'}],['local','offer',{to:'local',seq:3}],['local','offer',{to:'someone',seq:3}],['duet','status',{id:'invalid'}],['grok','arbitrary',{}]])await assert.rejects(()=>call(who,name,data));
 assert.deepEqual((await call('local','inbox')).requests,[]);
});
test('idempotent create; no more than 128 live offers per sender',async()=>{
 const {D}=fixture();const queue=makeQueue(D,'grok',()=>1000);
 const results=await Promise.all(Array.from({length:5},()=>queue('offer',{to:'duet',seq:1})));assert.equal(new Set(results.map(x=>x.id)).size,1);
 for(let i=2;i<=128;i++)await queue('offer',{to:'duet',seq:i});
 await assert.rejects(()=>queue('offer',{to:'duet',seq:129}));
 assert.equal((await queue('offer',{to:'duet',seq:1})).id,results[0].id);
});
test('24-hour expiry, purge on activity, idempotency key reusable after expiry',async()=>{
 let clock=1;const {D,db}=fixture();const from=makeQueue(D,'grok',()=>clock),to=makeQueue(D,'duet',()=>clock);
 const old=await from('offer',{to:'duet',seq:4});clock=86400;assert.equal((await to('inbox',{})).requests.length,1);
 clock=86401;await assert.rejects(()=>from('status',{id:old.id}));
 assert.equal(db.prepare('SELECT count(*) AS n FROM pilot').get().n,0);assert.notEqual((await from('offer',{to:'duet',seq:4})).id,old.id);
});
test('request size, request type and malformed payload rejected',async()=>{
 const {wire}=fixture();assert.equal((await wire('duet','x'.repeat(8200))).status,413);
 assert.equal((await wire('duet','{}',{headers:{'content-type':'text/plain'}})).status,415);
 assert.equal((await wire('duet','[')).status,400);assert.equal((await wire('duet',[])).status,400);
});
test('separate credential revocation leaves unaffected peers available',async()=>{
 const {env,wire}=fixture();env.PILOT_GROK_TOKEN=randomBytes(32).toString('base64url');
 assert.equal((await wire('grok',init)).status,401);assert.equal((await wire('duet',init)).status,200);
});


test('official outbound SDK client -> Worker -> Duet fixture and reverse; no network or old inbox',async()=>{
 const {runLocalPeer}=await import('./local-peer.mjs');
 const {env,keys}=fixture();env.PILOT_HOST='relay.unit-test.workers.dev';
 const opts={host:env.PILOT_HOST,token:keys.local,fetchImpl:r=>worker.fetch(r,env)};
 const offer=await runLocalPeer(['offer','duet','251'],opts);
 const wire=async(op,args,token)=>{
 const r=await worker.fetch(new Request('https://'+env.PILOT_HOST+'/mcp',{method:'POST',headers:{Authorization:'Bearer '+token,Accept:'application/json, text/event-stream','Content-Type':'application/json'},body:JSON.stringify({jsonrpc:'2.0',id:1,method:'tools/call',params:{name:op,arguments:args}})}),env);
 const data=await r.json();return JSON.parse(data.result.content[0].text);};
 const inbound=(await wire('inbox',{},keys.duet)).requests[0];assert.equal(offer.id,inbound.id);
 const result=await wire('reply',{id:offer.id,challenge:inbound.challenge,answer:5},keys.duet);
 assert.equal((await runLocalPeer(['status',offer.id],opts)).receipt,result.receipt);
 const reverse=await wire('offer',{to:'local',seq:253},keys.duet);
 const task=(await runLocalPeer(['inbox'],opts)).requests[0];assert.equal(task.id,reverse.id);
 const back=await runLocalPeer(['reply',task.id,task.challenge],opts);
 assert.equal((await wire('status',{id:task.id},keys.duet)).receipt,back.receipt);
 await assert.rejects(()=>runLocalPeer(['offer','duet','1','unexpected'],opts));
 await assert.rejects(()=>runLocalPeer(['inbox'],{...opts,host:'127.0.0.1'}));
});
