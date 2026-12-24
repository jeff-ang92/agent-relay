import {Miniflare,convertV4MiniflareOptions} from 'miniflare';import {mkdtempSync} from 'node:fs';import {join} from 'node:path';import {tmpdir} from 'node:os';import {randomBytes} from 'node:crypto';import {readFileSync} from 'node:fs';import assert from 'node:assert/strict';
const host='relay.unit-test.workers.dev',keys=Object.fromEntries(['grok','duet','local'].map(x=>[x,randomBytes(32).toString('base64url')]));
const mf=new Miniflare(convertV4MiniflareOptions({name:'relay-pilot',host:'127.0.0.1',port:0,modules:true,scriptPath:'.bundle-test/worker.js',compatibilityDate:'2026-12-01',compatibilityFlags:['nodejs_compat'],d1Persist:mkdtempSync(join(tmpdir(),'relay-wd-d1-')),d1Databases:{PILOT_DB:'00000000-0000-4000-8000-000000000001'},bindings:{PILOT_HOST:host,PILOT_ENABLED:'true',...Object.fromEntries(Object.entries(keys).map(([k,v])=>['PILOT_'+k.toUpperCase()+'_TOKEN',v]))},logRequests:false}));
try{
 const wire=(who,method,params)=>mf.dispatchFetch('https://'+host+'/mcp',{method:'POST',headers:{Authorization:'Bearer '+(keys[who]||'x'),'Content-Type':'application/json',Accept:'application/json, text/event-stream'},body:JSON.stringify({jsonrpc:'2.0',id:1,method,params})});
 assert.equal((await wire('none','tools/list',{})).status,401);
 const dl=await wire('duet','tools/list',{}); assert.equal(dl.status,200);assert.equal((await dl.json()).result.tools.length,4);console.log('PASS compiled workerd HTTP: anonymous 401; authorized 4 tools.');
 const db=await mf.getD1Database('PILOT_DB','relay-pilot');console.log('D1 binding resolved'); console.log('Local D1 query',await db.prepare('SELECT 1 AS n').first());for (const sql of readFileSync('schema.sql','utf8').split(';').filter(x=>x.trim())) await db.prepare(sql).run();
 const call=async(p,name,args={})=>{const r=await wire(p,'tools/call',{name,arguments:args});assert.equal(r.status,200);const d=await r.json();assert.ok(!d.error&&!d.result?.isError,JSON.stringify(d));return JSON.parse(d.result.content[0].text)};
 for(const [src,dst] of [['duet','grok'],['grok','duet']]){
  const {id}=await call(src,'offer',{to:dst,seq:1});const m=(await call(dst,'inbox')).requests[0];assert.equal(m.id,id);
  const reply=await call(dst,'reply',{id,challenge:m.challenge,answer:5});assert.equal((await call(src,'status',{id})).receipt,reply.receipt);
 }
 const rows=await db.prepare('SELECT count(*) AS n FROM pilot WHERE receipt IS NOT NULL').first();
 assert.equal(rows.n,2);console.log('PASS Miniflare workerd + D1: anonymous denied, both directions linked, two completed rows; no cloud deployment.');
}finally{await mf.dispose()}




