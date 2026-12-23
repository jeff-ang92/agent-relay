import {McpServer} from '@modelcontextprotocol/sdk/server/mcp.js';
import {WebStandardStreamableHTTPServerTransport} from '@modelcontextprotocol/sdk/server/webStandardStreamableHttp.js';
import {z} from 'zod';
import {makeQueue,peers} from './queue.mjs';
const uuid=z.string().uuid();
const shapes={offer:z.object({to:z.enum(['grok','duet','local']),seq:z.number().int().min(0).max(9999)}).strict(),inbox:z.object({}).strict(),reply:z.object({id:uuid,challenge:uuid,answer:z.literal(5)}).strict(),status:z.object({id:uuid}).strict()};
const desc={offer:'Create a canned arithmetic test for another pilot peer. No text or files.',inbox:'Read your pending canned tests and their challenge IDs.',reply:'Reply to your own inbound test with its challenge and the integer answer.',status:'Check your own test by ID and read its completion receipt.'};
const out=(status,msg)=>new Response(msg,{status,headers:{'Cache-Control':'no-store','Content-Type':'text/plain','X-Content-Type-Options':'nosniff'}});
function getPeer(header,env){
 const keys=peers.map(p=>env['PILOT_'+p.toUpperCase()+'_TOKEN']);
 if(keys.some(k=>typeof k!=='string'||!(/^[A-Za-z0-9_-]{43,128}$/).test(k))||new Set(keys).size!==keys.length)return null;
 // Platform timing-safe comparison of equal-length buffers; no credential in URLs or diagnostics.
 const supplied=header?.match(/^Bearer ([A-Za-z0-9_-]{43,128})$/)?.[1];if(!supplied)return null;
 const enc=new TextEncoder(); const a=enc.encode(supplied.padEnd(128,' '));
 let match=null;
 for(let i=0;i<keys.length;i++){const b=enc.encode(keys[i].padEnd(128,' '));if(crypto.subtle.timingSafeEqual(a,b))match=peers[i]}
 return match;
}
export default {
 async fetch(request,env){
  const url=new URL(request.url);
  if(env.PILOT_ENABLED!=='true'||!env.PILOT_HOST||url.hostname!==env.PILOT_HOST||url.protocol!=='https:'||url.port||url.pathname!=='/mcp'||url.search)return out(404,'Not found');
  // Browser-origin requests not used by the server-side clients.
  if(request.headers.has('origin'))return out(403,'Forbidden');
  const peer=getPeer(request.headers.get('authorization'),env);
  if(!peer)return out(401,'Authentication required');
  if(request.method!=='POST')return out(405,'POST required');
  if(!/^application\/json(?:\s*;|$)/i.test(request.headers.get('content-type')||''))return out(415,'JSON required');
  if(Number(request.headers.get('content-length')||0)>8192)return out(413,'Too large');
  const reader=request.body?.getReader();if(!reader)return out(400,'Bad request');
  try{
   const chunks=[];let size=0;
   for(;;){const {value,done}=await reader.read();if(done)break;size+=value.byteLength;if(size>8192){await reader.cancel();return out(413,'Too large')}chunks.push(value)}
   const bytes=new Uint8Array(size);let pos=0;for(const c of chunks){bytes.set(c,pos);pos+=c.length}
   const body=JSON.parse(new TextDecoder().decode(bytes));
   if(!body||typeof body!=='object'||Array.isArray(body)||body.jsonrpc!=='2.0')return out(400,'Bad request');
   if(!['initialize','notifications/initialized','ping','tools/list','tools/call'].includes(body.method))return Response.json({jsonrpc:'2.0',id:body.id??null,error:{code:-32601,message:'Method not found'}},{headers:{'Cache-Control':'no-store'}});
   if(body.method==='tools/call'&&(!Object.hasOwn(shapes,body.params?.name)||!shapes[body.params.name].safeParse(body.params.arguments??{}).success))return Response.json({jsonrpc:'2.0',id:body.id??null,error:{code:-32602,message:'Invalid tool input'}},{headers:{'Cache-Control':'no-store'}});
   const srv=new McpServer({name:'synthetic-relay-pilot',version:'0.1.0'});
   const run=makeQueue(env.PILOT_DB,peer);
   for(const [k,shape] of Object.entries(shapes))srv.registerTool(k,{description:desc[k],inputSchema:shape},async a=>{try{return {content:[{type:'text',text:JSON.stringify(await run(k,a))}]}}catch{return {isError:true,content:[{type:'text',text:'Unavailable or invalid request'}]}}});
   const tx=new WebStandardStreamableHTTPServerTransport({sessionIdGenerator:undefined,enableJsonResponse:true});
   await srv.connect(tx);
   try {
    const response=await tx.handleRequest(new Request(url,{method:'POST',headers:request.headers,body:bytes}),{parsedBody:body});
    const h=new Headers(response.headers);h.set('Cache-Control','no-store');return new Response(response.body,{status:response.status,headers:h});
   }finally{await srv.close()}
  }catch{return out(400,'Invalid request')}
 }
};

