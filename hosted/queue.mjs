export const peers=['grok','duet','local'];
const permitted=new Set(['grok:duet','duet:grok','local:duet','duet:local','local:grok','grok:local']);
const uid=/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const invalid=()=>{throw new Error('Invalid request')};
const hidden=()=>{throw new Error('Unavailable')};
const exact=(o,ks)=>!!o && typeof o==='object'&&!Array.isArray(o)&&Object.keys(o).sort().join(',')===[...ks].sort().join(',');
export function makeQueue(db,src,clock=()=>Math.floor(Date.now()/1000)){
 if (!db || !peers.includes(src)) throw new Error('Unavailable');
 const q=(s,...args)=>db.prepare(s).bind(...args);
 return async (op,o)=>{
  const n=clock();
  await q('DELETE FROM pilot WHERE expires<=?',n).run();
  if(op==='offer'){
    if(!exact(o,['to','seq'])||!permitted.has(src+':'+o.to)||!Number.isInteger(o.seq)||o.seq<0||o.seq>9999)invalid();
    const old=await q('SELECT id FROM pilot WHERE src=? AND dst=? AND seq=? AND expires>?',src,o.to,o.seq,n).first();
    if(old)return {id:old.id,duplicate:true};
    const id=crypto.randomUUID();
    await q('INSERT OR IGNORE INTO pilot(id,src,dst,seq,challenge,created,expires) SELECT ?,?,?,?,?,?,? WHERE (SELECT count(*) FROM pilot WHERE src=? AND expires>?)<128',id,src,o.to,o.seq,crypto.randomUUID(),n,n+86400,src,n).run();
    const row=await q('SELECT id FROM pilot WHERE src=? AND dst=? AND seq=? AND expires>?',src,o.to,o.seq,n).first();
    if(!row)throw new Error('Pilot limit reached');
    return {id:row.id,duplicate:row.id!==id};
  }
  if(op==='inbox'){
    if(!exact(o,[]))invalid();
    const r=await q('SELECT id,src,seq,challenge FROM pilot WHERE dst=? AND receipt IS NULL AND expires>? ORDER BY created,id LIMIT 256',src,n).all();
    return {requests:r.results.map(x=>({...x,question:'8 units in, 3 sold. How many remain?'}))};
  }
  if(op==='reply'){
    if(!exact(o,['id','challenge','answer'])||!uid.test(o.id)||!uid.test(o.challenge)||o.answer!==5)invalid();
    const row=await q('SELECT receipt FROM pilot WHERE id=? AND dst=? AND challenge=? AND expires>?',o.id,src,o.challenge,n).first();
    if(!row)hidden();
    if(!row.receipt)await q('UPDATE pilot SET receipt=? WHERE id=? AND dst=? AND challenge=? AND receipt IS NULL AND expires>?',crypto.randomUUID(),o.id,src,o.challenge,n).run();
    const closed=await q('SELECT receipt FROM pilot WHERE id=? AND dst=? AND expires>?',o.id,src,n).first();
    if(!closed?.receipt)hidden();
    return {id:o.id,answer:5,receipt:closed.receipt};
  }
  if(op==='status'){
    if(!exact(o,['id'])||!uid.test(o.id))invalid();
    const row=await q('SELECT id,src,dst,seq,receipt FROM pilot WHERE id=? AND (src=? OR dst=?) AND expires>?',o.id,src,src,n).first();
    if(!row)hidden();
    return {id:row.id,from:row.src,to:row.dst,seq:row.seq,closed:!!row.receipt,...(row.receipt?{answer:5,receipt:row.receipt}:{})};
  }
  invalid();
 };
}

