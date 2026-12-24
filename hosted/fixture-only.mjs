import app from './worker.mjs';
export default {async fetch(req,env){
 const path=new URL(req.url).pathname;
 if(path!='/mcp')return new Response(null,{status:404});
 return app.fetch(new Request('https://relay.unit-test.workers.dev/mcp',req),env);
}};