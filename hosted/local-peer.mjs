import {Client} from '@modelcontextprotocol/sdk/client/index.js';
import {StreamableHTTPClientTransport} from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import {pathToFileURL} from 'node:url';
export async function runLocalPeer(args,{host,token,fetchImpl=fetch}={}){
 if(typeof host!=='string'||!(/^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.workers\.dev$/).test(host)||!token||!(/^[A-Za-z0-9_-]{43,128}$/).test(token))throw new Error('Missing approved workers.dev host or scoped local pilot credential');
 const [op,...rest]=args;let data;
 const uid=/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
 if(op==='offer'&&rest.length===2&&['duet','grok'].includes(rest[0])&&/^(0|[1-9][0-9]{0,3})$/.test(rest[1]))data={to:rest[0],seq:Number(rest[1])};
 else if(op==='inbox'&&rest.length===0)data={};
 else if(op==='status'&&rest.length===1&&uid.test(rest[0]))data={id:rest[0]};
 else if(op==='reply'&&rest.length===2&&uid.test(rest[0])&&uid.test(rest[1]))data={id:rest[0],challenge:rest[1],answer:5};
 else throw new Error('Expected: offer <duet|grok> <0..9999>, inbox, status <id>, or reply <id> <challenge>');
 const u=new URL('https://'+host+'/mcp');
 // Outbound POST only. No redirects, background event streams, other hosts, local files, incoming servers or file sync.
 const securedFetch=async(input,init)=>{
   const r=new Request(input,init);
   if(r.url!==u.href||!['GET','POST','DELETE'].includes(r.method))throw Error('Unapproved destination');
   if(r.method!=='POST')return new Response(null,{status:405});
   return fetchImpl(new Request(r,{redirect:'error'}));
 };
 const client=new Client({name:'local-synthetic-peer',version:'0.1.0'});
 const tx=new StreamableHTTPClientTransport(u,{fetch:securedFetch,requestInit:{headers:{Authorization:'Bearer '+token}}});
 try{
   await client.connect(tx);const res=await client.callTool({name:op,arguments:data});
   if(res.isError===true||res.content?.length!==1||res.content[0].type!=='text')throw Error('Unverified response');
   return JSON.parse(res.content[0].text);
 }finally{await client.close()}
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
 try{const output=await runLocalPeer(process.argv.slice(2),{host:process.env.PILOT_APPROVED_HOST,token:process.env.PILOT_LOCAL_TOKEN});console.log(JSON.stringify(output))}
 catch{console.error('Synthetic relay call did not complete. Check the exact host, scoped credential and arguments; no credential is printed.');process.exitCode=1}
}

