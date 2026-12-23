"""Synthetic wire tests only; no provider model calls or user settings."""
import concurrent.futures, contextlib, http.client, io, json, os, subprocess, sys, tempfile, threading, unittest
from pathlib import Path
import relay
class RelayTest(unittest.TestCase):
 def setUp(self):
    self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
    self.h=Path(self.tmp.name);relay.initialize(self.h)
    self.db=relay.conn(self.h);self.addCleanup(self.db.close)
    self.t={p:relay.pair(self.db,p) for p in ("codex","grok-build","claude","agy","assistant","grok-bot","duet","gemini","other")}
    for p in self.t:
        if p not in ("codex","other"):relay.link(self.db,"codex",p)
    self.n=0
 def call(self,peer,tool,**kw):return relay.dispatch(self.db,relay.identify(self.db,self.t[peer]),tool,kw)
 def ask(self,a,b,key="k"):return self.call(a,"offer",to=b,key=key,text="Synthetic ping.")["id"]
 def test_all_named_roles_go_both_directions(self):
    for peer in ("grok-build","claude","agy","assistant","grok-bot","duet","gemini"):
      for a,b in (("codex",peer),(peer,"codex")):
        uid=self.ask(a,b,"k_"+b)
        self.assertIn(uid,[i["id"] for i in self.call(b,"inbox")["requests"]])
        self.call(b,"reply",id=uid,text="Synthetic pong.")
        self.assertEqual(self.call(a,"status",id=uid)["reply"],"Synthetic pong.")
 def test_client_identity_and_routes(self):
    with self.assertRaises(relay.Refused):relay.identify(self.db,"wrong")
    u=self.ask("codex","grok-bot")
    for fn in [lambda:self.call("other","status",id=u),lambda:self.call("codex","offer",to="other",key="r",text="no"),lambda:self.call("other","reply",id=u,text="no"),lambda:self.call("codex","reply",id=u,text="no")]:
      with self.assertRaises(relay.Refused):fn()
 def test_duplicates_and_closed_replies(self):
    u=self.ask("codex","grok-bot");self.assertEqual(self.ask("codex","grok-bot"),u)
    with self.assertRaises(relay.Refused):self.call("codex","offer",to="grok-bot",key="k",text="changed")
    self.call("grok-bot","reply",id=u,text="done");self.assertTrue(self.call("grok-bot","reply",id=u,text="done")["duplicate"])
    with self.assertRaises(relay.Refused):self.call("grok-bot","reply",id=u,text="loop")
    self.assertEqual([],self.call("grok-bot","inbox")["requests"])
 def test_paging_bound_and_reopen(self):
    for i in range(32):self.ask("codex","grok-bot","k"+str(i))
    with self.assertRaises(relay.Refused):self.ask("codex","grok-bot","overflow")
    page=self.call("grok-bot","inbox");self.assertEqual(10,len(page["requests"]))
    second=self.call("grok-bot","inbox",after=page["next_after"]);self.assertNotEqual(page["requests"][0]["id"],second["requests"][0]["id"])
    with contextlib.closing(relay.conn(self.h)) as d:self.assertEqual(32,d.execute("select count(*) from jobs").fetchone()[0])
 def test_no_new_request_from_notification(self):
    out=relay.rpc(self.db,"codex",{"jsonrpc":"2.0","method":"tools/call","params":{"name":"offer","arguments":{"to":"grok-bot","key":"x","text":"test"}}})
    self.assertIsNone(out);self.assertFalse(self.call("grok-bot","inbox")["requests"])
 def test_unsafe_shapes_and_tool_names_refused(self):
    for f in [lambda:self.call("codex","exec",command="foo"),lambda:self.call("codex","offer",to="grok-bot",key="x",text="a"*2001),lambda:self.call("codex","offer",to="grok-bot",key="x",text="one",sender="grok-bot"),lambda:self.call("codex","offer",to="codex",key="x",text="self"),lambda:self.call("codex","inbox",after=-1)]:
      with self.assertRaises(relay.Refused):f()
 def test_cli_revocation_invalidates_key_and_routes(self):
    r=subprocess.run([sys.executable,str(Path(relay.__file__).resolve()),"--home",str(self.h),"revoke","grok-bot"],capture_output=True,timeout=5)
    self.assertEqual(r.returncode,0)
    with self.assertRaises(relay.Refused):relay.identify(self.db,self.t["grok-bot"])
    with self.assertRaises(relay.Refused):self.ask("codex","grok-bot")
 def test_concurrent_retry_same_id(self):
    def offer(n):
      with contextlib.closing(relay.conn(self.h)) as d:return relay.dispatch(d,"codex","offer",{"to":"grok-bot","key":"stable","text":"ping"})["id"]
    with concurrent.futures.ThreadPoolExecutor(6) as pool:self.assertEqual(1,len(set(pool.map(offer,range(12)))))
 def test_stdio_and_http_cross_transport(self):
    s=relay.server(self.h);t=threading.Thread(target=s.serve_forever,daemon=True);t.start();self.addCleanup(s.server_close);self.addCleanup(s.shutdown)
    self.assertEqual(s.server_address[0],"127.0.0.1")
    p=s.server_port
    def wire_http(token,body,override=None):
      h=http.client.HTTPConnection("127.0.0.1",p,timeout=5)
      headers={"Authorization":"Bearer "+token,"Content-Type":"application/json","Accept":"application/json, text/event-stream",**(override or {})}
      h.request("POST","/mcp",json.dumps(body).encode(),headers);res=h.getresponse();status=res.status;raw=res.read();h.close()
      return status,json.loads(raw) if raw else None
    def req(method,params={}):
      self.n+=1;return {"jsonrpc":"2.0","id":self.n,"method":method,"params":params}
    def operation(tool,**args):return req("tools/call",{"name":tool,"arguments":args})
    def val(x):return json.loads(x["result"]["content"][0]["text"])
    def stdio(peer,body):
      path=self.h/"synthetic.key";path.write_text(self.t[peer],encoding="ascii")
      args=[sys.executable,str(Path(relay.__file__).resolve()),"--home",str(self.h),"stdio",peer]
      r=subprocess.run(args,input=json.dumps(body)+"\n",text=True,encoding="utf-8",capture_output=True,timeout=5,env={**os.environ,"AGENT_RELAY_TOKEN_FILE":str(path)},check=True)
      return json.loads(r.stdout)
    init=req("initialize",{"protocolVersion":"2025-06-18"});self.assertEqual("2025-06-18",stdio("codex",init)["result"]["protocolVersion"])
    self.assertEqual(5,len(stdio("codex",req("tools/list"))["result"]["tools"]))
    self.assertEqual(200,wire_http(self.t["grok-bot"],init)[0]);self.assertEqual(202,wire_http(self.t["grok-bot"],{"jsonrpc":"2.0","method":"notifications/initialized"})[0])
    self.assertEqual(401,wire_http("wrong",init)[0]);self.assertEqual(403,wire_http(self.t["grok-bot"],init,{"Origin":"https://unrelated.invalid"})[0]);self.assertEqual(403,wire_http(self.t["grok-bot"],init,{"Host":"unknown.invalid"})[0])
    a=val(stdio("codex",operation("offer",to="grok-bot",key="alpha",text="Alpha")))["id"]
    self.assertEqual(a,val(wire_http(self.t["grok-bot"],operation("inbox"))[1])["requests"][0]["id"])
    self.assertTrue(val(wire_http(self.t["grok-bot"],operation("reply",id=a,text="Alpha reply"))[1])["closed"])
    self.assertEqual("Alpha reply",val(stdio("codex",operation("status",id=a)))["reply"])
    b=val(wire_http(self.t["grok-bot"],operation("offer",to="codex",key="beta",text="Beta"))[1])["id"]
    self.assertEqual(b,val(stdio("codex",operation("inbox")))["requests"][0]["id"])
    val(stdio("codex",operation("reply",id=b,text="Beta reply")))
    self.assertEqual("Beta reply",val(wire_http(self.t["grok-bot"],operation("status",id=b))[1])["reply"])
if __name__=="__main__":unittest.main(verbosity=2)
