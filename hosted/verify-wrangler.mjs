import {Miniflare,convertV4MiniflareOptions} from 'miniflare';import {mkdtempSync} from 'node:fs';import {join} from 'node:path';import {tmpdir} from 'node:os';import {randomBytes} from 'node:crypto';import {readFileSync} from 'node:fs';import assert from 'node:assert/strict';
const host='relay.unit-test.workers.dev',keys=Object.fromEntries(['grok','duet','local'].map(x=>[x,randomBytes(32).toString('base64url')]));
const dbPath=mkdtempSync(join(tmpdir(),'relay-local-d1-'));
import {execFileSync} from 'node:child_process';import {unstable_dev} from 'wrangler';
const sql=(args)=>execFileSync(process.execPath,['node_modules/wrangler/bin/wrangler.js','d1','execute','PILOT_DB','--local','--config','bundle-test.json','--persist-to',dbPath,'--json',...args],{encoding:'utf8'});
sql(['--file','schema.sql']);
const vars={PILOT_HOST:host,PILOT_ENABLED:'true',...Object.fromEntries(Object.entries(keys).map(([k,v])=>['PILOT_'+k.toUpperCase()+'_TOKEN',v]))};
const mf=await unstable_dev('fixture-only.mjs',{config:'bundle-test.json',ip:'127.0.0.1',port:0,local:true,persistTo:dbPath,persist:true,vars,logLevel:'none',experimental:{forceLocal:true,disableDevRegistry:true,disableExperimentalWarning:true,watch:false}});
try{
 const wire=(who,method,params)=>mf.fetch('/mcp',{method:'POST',headers:{Authorization:'Bearer '+(keys[who]||'x'),'Content-Type':'application/json',Accept:'application/json, text/event-stream'},body:JSON.stringify({jsonrpc:'2.0',id:1,method,params})});
 assert.equal((await wire('none','tools/list',{})).status,401);
 const dl=await wire('duet','tools/list',{}); assert.equal(dl.status,200);assert.equal((await dl.json()).result.tools.length,4);console.log('PASS compiled workerd HTTP: anonymous 401; authorized 4 tools.');
 const call=async(p,name,args={})=>{const r=await wire(p,'tools/call',{name,arguments:args});assert.equal(r.status,200);const d=await r.json();assert.ok(!d.error&&!d.result?.isError,JSON.stringify(d));return JSON.parse(d.result.content[0].text)};
 for(const [src,dst] of [['duet','grok'],['grok','duet']]){
  const {id}=await call(src,'offer',{to:dst,seq:1});const m=(await call(dst,'inbox')).requests[0];assert.equal(m.id,id);
  const reply=await call(dst,'reply',{id,challenge:m.challenge,answer:5});assert.equal((await call(src,'status',{id})).receipt,reply.receipt);
 }
 }finally{await mf.stop()}
const rows=JSON.parse(sql(['--command','SELECT count(*) AS n FROM pilot WHERE receipt IS NOT NULL']));
assert.equal(rows[0].results[0].n,2);console.log('PASS bundled Worker, real local D1: two peer round trips, linked receipts and 2 stored rows.');