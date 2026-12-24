"""Synthetic wire tests only; no provider model calls or user settings."""
import concurrent.futures, contextlib, http.client, io, json, os, sqlite3, subprocess, sys, tempfile, threading, unittest
from pathlib import Path
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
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
 def test_exhaustion_and_one_slot_recovery(self):
    ids=[self.ask("codex","grok-bot","k"+str(i)) for i in range(32)]
    def overflow():self.ask("codex","claude","next")
    with self.assertRaisesRegex(relay.Refused,"Pending request limit reached"):overflow()
    self.assertEqual(ids[0],self.ask("codex","grok-bot","k0"))
    self.ask("claude","codex","k0")  # independent sender budget
    with contextlib.closing(relay.conn(self.h)) as d:
        with self.assertRaisesRegex(relay.Refused,"Pending request limit reached"):
            relay.dispatch(d,"codex","offer",{"to":"claude","key":"next","text":"Synthetic ping."})
    u=ids[0]
    self.assertFalse(self.call("codex","cancel",id=u)["duplicate"])
    self.assertTrue(self.call("codex","cancel",id=u)["duplicate"])
    self.assertEqual(u,self.ask("codex","grok-bot","k0"))
    with self.assertRaises(relay.Refused):self.ask("codex","claude","k0")
    with self.assertRaises(relay.Refused):self.call("codex","offer",to="grok-bot",key="k0",text="changed")
    overflow()
    with self.assertRaisesRegex(relay.Refused,"Pending request limit reached"):self.ask("codex","claude","extra")
    self.assertEqual(33,self.db.execute("SELECT count(*) FROM jobs WHERE src='codex'").fetchone()[0])

 def test_cancel_history_and_terminal_retries(self):
    u=self.ask("codex","claude")
    original=self.call("codex","status",id=u)
    self.assertEqual("pending",original["state"])
    self.assertIsNone(original["cancelled_at"])
    self.assertTrue(self.call("codex","cancel",id=u)["closed"])
    row=self.call("claude","status",id=u)
    self.assertEqual("cancelled",row["state"])
    self.assertTrue(row["cancelled_at"])
    for key in ("id","sender","recipient","text","created_at","reply","replied_at"):
        self.assertEqual(original[key],row[key])
    with self.assertRaises(relay.Refused):self.call("claude","reply",id=u,text="late")
    self.assertEqual([],self.call("claude","inbox")["requests"])
    with contextlib.closing(relay.conn(self.h)) as d:
        self.assertTrue(relay.dispatch(d,"codex","cancel",{"id":u})["duplicate"])
        self.assertEqual(row,relay.dispatch(d,"codex","status",{"id":u}))
    v=self.ask("codex","claude","second")
    self.call("claude","reply",id=v,text="done")
    with self.assertRaises(relay.Refused):self.call("codex","cancel",id=v)
    self.assertTrue(self.call("claude","reply",id=v,text="done")["duplicate"])
    reply=self.call("codex","status",id=v)
    self.assertEqual(("replied","done",None),(reply["state"],reply["reply"],reply["cancelled_at"]))
    self.assertTrue(reply["replied_at"])
    self.assertEqual([],self.call("codex","outbox")["requests"])

 def test_cancel_authority_validation_and_notifications(self):
    u=self.ask("codex","claude")
    for peer,uid in [("claude",u),("other",u),("grok-bot",u),("codex","0"*36)]:
        with self.assertRaisesRegex(relay.Refused,"^Request unavailable[.]$"):
            self.call(peer,"cancel",id=uid)
    for args in ({},{"id":u,"sender":"codex"},{"id":True},{"id":"bad"},{"id":u,"text":"extra"}):
        with self.assertRaises(relay.Refused):self.call("codex","cancel",**args)
    for cursor in [-1,True,2**63,"0"]:
        with self.assertRaises(relay.Refused):self.call("codex","outbox",after=cursor)
    with self.assertRaises(relay.Refused):self.call("other","outbox",sender="codex")
    self.assertIsNone(relay.rpc(self.db,"codex",{"jsonrpc":"2.0","method":"tools/call","params":{"name":"cancel","arguments":{"id":u}}}))
    self.assertEqual("pending",self.call("codex","status",id=u)["state"])
    self.call("codex","cancel",id=u)
    for tool in ("status","cancel"):
        with self.assertRaisesRegex(relay.Refused,"^Request unavailable[.]$"):self.call("other",tool,id=u)

 def test_outbox_pagination_and_visibility(self):
    ids=[self.ask("codex","claude","k"+str(i)) for i in range(24)]
    self.ask("grok-bot","codex")
    self.call("codex","cancel",id=ids[10])
    self.call("claude","reply",id=ids[12],text="done")
    for owner,tool in (("codex","outbox"),("claude","inbox")):
        cursor=0;found=[]
        for size in (10,10,2,0):
            page=self.call(owner,tool,after=cursor)
            rows=page["requests"]
            self.assertEqual(size,len(rows))
            self.assertEqual(rows[-1]["seq"] if rows else cursor,page["next_after"])
            cursor=page["next_after"]
            found.extend(r["id"] for r in rows)
            if tool=="outbox":
                for r in rows:
                    self.assertEqual({"seq","id","recipient","created_at"},set(r))
                    self.assertEqual("claude",r["recipient"])
        self.assertEqual([u for i,u in enumerate(ids) if i not in (10,12)],found)
    for peer in ("other","claude"):self.assertEqual([],self.call(peer,"outbox")["requests"])

 def test_cancel_after_unlink_or_recipient_revocation(self):
    for peer,cmd in (("claude",["unlink","codex","claude"]),("grok-bot",["revoke","grok-bot"])):
        u=self.ask("codex",peer,peer)
        subprocess.run([sys.executable,relay.__file__,"--home",str(self.h),*cmd],capture_output=True,check=True,timeout=5)
        self.assertEqual([u],[r["id"] for r in self.call("codex","outbox")["requests"]])
        self.call("codex","cancel",id=u)
        self.assertEqual("cancelled",self.call("codex","status",id=u)["state"])
        with self.assertRaisesRegex(relay.Refused,"No approved route"):self.ask("codex",peer,peer)
    with self.assertRaises(relay.Refused):self.call("grok-bot","status",id=u)

 def test_terminal_races(self):
    def race(u,operations):
        gate=threading.Barrier(len(operations),timeout=5)
        def run(op):
            with contextlib.closing(relay.conn(self.h)) as d:
                peer="codex" if op=="cancel" else "claude"
                me=relay.identify(d,self.t[peer])
                gate.wait()
                try:return relay.dispatch(d,me,op,{"id":u} if op=="cancel" else {"id":u,"text":"answer"})
                except relay.Refused as exc:
                    self.assertEqual("Request is already closed.",str(exc))
                    return None
        with concurrent.futures.ThreadPoolExecutor(len(operations)) as pool:return list(pool.map(run,operations))
    u=self.ask("codex","claude")
    results=race(u,["cancel"]*6)
    self.assertEqual(1,sum(not r["duplicate"] for r in results))
    for i in range(8):
        u=self.ask("codex","claude","race"+str(i))
        cancel,reply=race(u,["cancel","reply"])
        self.assertNotEqual(cancel is None,reply is None)
        self.assertFalse((cancel or reply)["duplicate"])
        row=self.call("codex","status",id=u)
        self.assertEqual("cancelled" if cancel else "replied",row["state"])
        self.assertEqual(None if cancel else "answer",row["reply"])
        self.assertEqual(bool(cancel),bool(row["cancelled_at"]))
        self.assertEqual(bool(reply),bool(row["replied_at"]))

 def test_revoked_sender_cannot_recover(self):
    u=self.ask("codex","claude")
    me=relay.identify(self.db,self.t["codex"])
    subprocess.run([sys.executable,relay.__file__,"--home",str(self.h),"revoke","codex"],capture_output=True,check=True,timeout=5)
    with self.assertRaises(relay.Refused):self.call("codex","cancel",id=u)
    # A transport may have authenticated just before the writer lock was acquired.
    with self.assertRaises(relay.Refused):relay.dispatch(self.db,me,"cancel",{"id":u})
    self.assertEqual([],relay.dispatch(self.db,me,"outbox",{})["requests"])
    self.assertEqual("pending",self.call("claude","status",id=u)["state"])

 def test_legacy_concurrent_first_open(self):
    home=self.h/"old"
    home.mkdir()
    # Frozen schema from the draft. Exercise migration of populated history.
    with contextlib.closing(sqlite3.connect(relay.dbfile(home))) as d:
        d.executescript("""CREATE TABLE peers(name TEXT PRIMARY KEY, digest TEXT NOT NULL UNIQUE);
CREATE TABLE routes(src TEXT NOT NULL, dst TEXT NOT NULL, PRIMARY KEY(src,dst));
CREATE TABLE jobs(seq INTEGER PRIMARY KEY, uid TEXT UNIQUE NOT NULL,
src TEXT NOT NULL, dst TEXT NOT NULL, client_key TEXT NOT NULL,
body TEXT NOT NULL, reply TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP,
replied_at TEXT, UNIQUE(src,client_key));""")
        token=relay.pair(d,"a");relay.pair(d,"b");relay.link(d,"a","b")
        u="a"*36;v="b"*36
        with d:
            d.executemany("INSERT INTO jobs(uid,src,dst,client_key,body,reply,replied_at) VALUES (?,'a','b',?,'old',?,?)",
                          [(u,"first",None,None),(v,"second","answer","2026-01-01 00:00:00")])
        before=d.execute("SELECT * FROM jobs ORDER BY seq").fetchall()
    gate=threading.Barrier(6,timeout=5)
    def open_old(_):
        gate.wait()
        with contextlib.closing(relay.conn(home)) as d:
            return [tuple(r) for r in d.execute("SELECT * FROM jobs ORDER BY seq")]
    with concurrent.futures.ThreadPoolExecutor(6) as pool:
        for rows in pool.map(open_old,range(6)):self.assertEqual([r+(None,None,None,None) for r in before],rows)
    with contextlib.closing(relay.conn(home)) as d:
        me=relay.identify(d,token)
        self.assertEqual("replied",relay.dispatch(d,me,"status",{"id":v})["state"])
        relay.dispatch(d,me,"cancel",{"id":u})
        self.assertEqual({"id":u,"duplicate":True},relay.dispatch(d,me,"offer",{"to":"b","key":"first","text":"old"}))
        with self.assertRaises(sqlite3.IntegrityError),d:
            d.execute("UPDATE jobs SET reply='late' WHERE uid=?",(u,))
        self.assertEqual("ok",d.execute("PRAGMA integrity_check").fetchone()[0])
    with contextlib.closing(relay.conn(home)) as d:
        self.assertEqual("cancelled",relay.dispatch(d,me,"status",{"id":u})["state"])

 def test_concurrent_offers_for_one_recovered_slot(self):
    ids=[self.ask("codex","claude","k"+str(i)) for i in range(32)]
    self.call("codex","cancel",id=ids[0])
    gate=threading.Barrier(6,timeout=5)
    def compete(i):
        with contextlib.closing(relay.conn(self.h)) as d:
            gate.wait()
            try:return relay.dispatch(d,"codex","offer",{"to":"claude","key":"new"+str(i),"text":"ping"})
            except relay.Refused as exc:
                self.assertEqual("Pending request limit reached.",str(exc))
                return None
    with concurrent.futures.ThreadPoolExecutor(6) as pool:
        self.assertEqual(1,sum(bool(r) for r in pool.map(compete,range(6))))

 def test_expiry_default_validation_and_idempotency(self):
    self.freeze_clock()
    plain=self.ask("codex","claude","plain")
    params={"key":"timed","to":"claude","text":"timed request"}
    for bad in (None,False,True,0,-1,1.0,"5",[],{},relay.MAX_TTL+1,2**100):
        with self.assertRaises(relay.Refused):self.call("codex","offer",**params,ttl_seconds=bad)
    with self.assertRaises(relay.Refused):self.call("codex","offer",**params,expires_at="tomorrow")
    with self.assertRaises(relay.Refused):self.call("codex","offer",to="other",key="x",text="x",ttl_seconds=1)
    self.assertEqual(1,self.db.execute("SELECT count(*) FROM jobs").fetchone()[0])
    timed=self.call("codex","offer",**params,ttl_seconds=relay.MAX_TTL)["id"]
    row=self.call("codex","status",id=timed)
    self.assertEqual(relay.MAX_TTL,row["ttl_seconds"])
    self.assertEqual(relay.stamp(self.now+timedelta(seconds=relay.MAX_TTL)),row["expires_at"])
    self.now+=timedelta(seconds=2)
    self.assertEqual({"id":timed,"duplicate":True},self.call("codex","offer",**params,ttl_seconds=relay.MAX_TTL))
    for change in ({},{"ttl_seconds":10}):
        with self.assertRaisesRegex(relay.Refused,"Key already used"):self.call("codex","offer",**params,**change)
    with self.assertRaises(relay.Refused):
        self.call("codex","offer",key="plain",to="claude",text="Synthetic ping.",ttl_seconds=1)
    self.assertEqual(row,self.call("claude","status",id=timed))
    self.now+=timedelta(days=3650)
    self.assertEqual("expired",self.call("codex","status",id=timed)["state"])
    self.assertEqual({"id":timed,"duplicate":True},self.call("codex","offer",**params,ttl_seconds=relay.MAX_TTL))
    self.assertEqual("expired",self.call("codex","status",id=timed)["state"])
    untouched=self.call("claude","status",id=plain)
    self.assertEqual("pending",untouched["state"])
    for k in ("ttl_seconds","expires_at","expired_at"):self.assertIsNone(untouched[k])
    self.assertEqual([plain],[r["id"] for r in self.call("claude","inbox")["requests"]])

 def freeze_clock(self):
    self.now=datetime(2026,12,24,23,59,59,725000,tzinfo=timezone.utc)
    clock=patch.object(relay,"utcnow",new=lambda:self.now)
    clock.start();self.addCleanup(clock.stop)

 def timed(self,key="timed",ttl=1):
    return self.call("codex","offer",to="claude",key=key,text="timed request",ttl_seconds=ttl)["id"]

 def test_expiry_boundary_history_and_reopen(self):
    self.freeze_clock()
    u=self.timed()
    original=self.call("claude","status",id=u)
    self.now+=timedelta(microseconds=999999)
    self.assertEqual("pending",self.call("codex","status",id=u)["state"])
    for p,op in (("codex","outbox"),("claude","inbox")):
        self.assertEqual(original["expires_at"],self.call(p,op)["requests"][0]["expires_at"])
    self.now+=timedelta(microseconds=1)
    for p,op,args in (("other","status",{}),("other","cancel",{}),("claude","cancel",{}),("codex","reply",{"text":"bad"})):
        with self.assertRaisesRegex(relay.Refused,"Request unavailable"):self.call(p,op,id=u,**args)
    self.assertIsNone(self.db.execute("SELECT expired_at FROM jobs").fetchone()[0])
    with contextlib.closing(relay.conn(self.h)) as d:
        expired=relay.dispatch(d,"claude","status",{"id":u})
    self.assertEqual({**original,"state":"expired","expired_at":original["expires_at"]},expired)
    self.now-=timedelta(days=1)  # a recorded expiry is irreversible
    self.assertEqual(expired,self.call("codex","status",id=u))
    with self.assertRaisesRegex(relay.Refused,"expired"):self.call("claude","reply",id=u,text="late")
    with self.assertRaisesRegex(relay.Refused,"expired"):self.call("codex","cancel",id=u)
    for clause in ("reply='late'","cancelled_at=CURRENT_TIMESTAMP"):
        with self.assertRaises(sqlite3.IntegrityError),self.db:
            self.db.execute("UPDATE jobs SET "+clause+" WHERE uid=?",(u,))

 def test_late_terminal_call_commits_expiry_before_error(self):
    self.freeze_clock()
    for peer,op,args in (("codex","cancel",{}),("claude","reply",{"text":"late"})):
        u=self.timed(op)
        self.now+=timedelta(seconds=1)
        with self.assertRaisesRegex(relay.Refused,"expired"):self.call(peer,op,id=u,**args)
        with contextlib.closing(relay.conn(self.h)) as d:
            row=d.execute("SELECT expired_at,expires_at,reply,cancelled_at FROM jobs WHERE uid=?",(u,)).fetchone()
            self.assertEqual((relay.stamp(self.now),relay.stamp(self.now),None,None),tuple(row))

 def test_expiry_refills_both_paged_views(self):
    self.freeze_clock()
    for turn,(peer,tool) in enumerate((("claude","inbox"),("codex","outbox"))):
        for i in range(11):self.timed(f"due{turn}_{i}")
        live=[self.timed(f"live{turn}_{i}",60) for i in range(12)]
        self.now+=timedelta(seconds=1)
        page=self.call(peer,tool)
        self.assertEqual(live[:10],[r["id"] for r in page["requests"]])
        tail=self.call(peer,tool,after=page["next_after"])
        self.assertEqual(live[10:],[r["id"] for r in tail["requests"]])
        for u in live:self.call("codex","cancel",id=u)

 def test_expiry_recovers_one_slot_under_contention(self):
    self.freeze_clock()
    u=self.timed()
    for i in range(31):self.ask("codex","claude","plain"+str(i))
    with self.assertRaisesRegex(relay.Refused,"Pending request limit"):self.ask("codex","claude","full")
    self.now+=timedelta(seconds=1)
    gate=threading.Barrier(6,timeout=5)
    def compete(i):
        with contextlib.closing(relay.conn(self.h)) as d:
            gate.wait()
            try:return relay.dispatch(d,"codex","offer",{"to":"claude","key":"next"+str(i),"text":"ping"})
            except relay.Refused as exc:
                self.assertEqual("Pending request limit reached.",str(exc))
                return None
    with concurrent.futures.ThreadPoolExecutor(6) as pool:
        self.assertEqual(1,sum(bool(r) for r in pool.map(compete,range(6))))
    self.assertEqual("expired",self.call("codex","status",id=u)["state"])
    self.assertEqual(33,self.db.execute("SELECT count(*) FROM jobs").fetchone()[0])
    self.assertEqual(32,self.db.execute("SELECT count(*) FROM jobs WHERE "+relay.PENDING).fetchone()[0])

 def test_expiry_beats_writers_queued_across_deadline(self):
    self.freeze_clock()
    u=self.timed()
    # Both callers begin before the deadline. A third connection observes
    # expiry while both of them are queued behind the held SQLite writer.
    events={op:threading.Event() for op in ("reply","cancel","status")}
    def worker(op):
        with contextlib.closing(relay.conn(self.h)) as d:
            peer="claude" if op=="reply" else "codex"
            me=relay.identify(d,self.t[peer])
            d.set_trace_callback(lambda sql:events[op].set() if sql=="BEGIN IMMEDIATE" else None)
            if op=="status":return relay.dispatch(d,me,op,{"id":u})
            args={"id":u,"text":"late"} if op=="reply" else {"id":u}
            with self.assertRaisesRegex(relay.Refused,"expired"):relay.dispatch(d,me,op,args)
    with concurrent.futures.ThreadPoolExecutor(3) as pool:
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            reply=pool.submit(worker,"reply");cancel=pool.submit(worker,"cancel")
            self.assertTrue(events["reply"].wait(3) and events["cancel"].wait(3))
            self.now+=timedelta(seconds=1)
            status=pool.submit(worker,"status")
            self.assertTrue(events["status"].wait(3))
        reply.result();cancel.result()
        row=status.result()
    self.assertEqual("expired",row["state"])
    self.assertEqual(row["expires_at"],row["expired_at"])
    self.assertIsNone(row["reply"]);self.assertIsNone(row["cancelled_at"])

 def test_predeadline_winner_survives_competing_expiry(self):
    self.freeze_clock()
    for first,second in (("reply","cancel"),("cancel","reply")):
        u=self.timed(first)
        selected=threading.Event();release=threading.Event()
        waiting={op:threading.Event() for op in (second,"status")}
        def worker(op):
            with contextlib.closing(relay.conn(self.h)) as d:
                me=relay.identify(d,self.t["claude" if op=="reply" else "codex"])
                def trace(sql):
                    if op==first and sql.startswith("UPDATE jobs SET"):
                        selected.set();release.wait(5)
                    elif op!=first and sql=="BEGIN IMMEDIATE":waiting[op].set()
                d.set_trace_callback(trace)
                args={"id":u,"text":"answer"} if op=="reply" else {"id":u}
                if op!=second:return relay.dispatch(d,me,op,args)
                with self.assertRaisesRegex(relay.Refused,"already closed"):relay.dispatch(d,me,op,args)
        with concurrent.futures.ThreadPoolExecutor(3) as pool:
            winner=pool.submit(worker,first)
            try:
                self.assertTrue(selected.wait(3))
                self.now+=timedelta(seconds=1)
                loser=pool.submit(worker,second);expiry=pool.submit(worker,"status")
                self.assertTrue(waiting[second].wait(3) and waiting["status"].wait(3))
            finally:release.set()
            self.assertFalse(winner.result()["duplicate"])
            loser.result()
            row=expiry.result()
        self.assertEqual("replied" if first=="reply" else "cancelled",row["state"])
        self.assertIsNone(row["expired_at"])
        self.assertEqual("answer" if first=="reply" else None,row["reply"])
        self.assertEqual(first=="cancel",row["cancelled_at"] is not None)
        self.assertTrue(worker(first)["duplicate"])
        self.assertEqual(row,self.call("codex","status",id=u))

 def test_expiry_race_with_multiple_simultaneous_observers(self):
    self.freeze_clock()
    for iteration in range(4):
        u=self.timed(str(iteration))
        self.now+=timedelta(seconds=1)
        ops=("reply","cancel","inbox","outbox","status","status")
        gate=threading.Barrier(len(ops),timeout=5)
        def compete(op):
            with contextlib.closing(relay.conn(self.h)) as d:
                me=relay.identify(d,self.t["claude" if op in ("inbox","reply") else "codex"])
                gate.wait()
                if op in ("inbox","outbox"):
                    self.assertEqual([],relay.dispatch(d,me,op,{})["requests"])
                elif op=="status":
                    self.assertEqual("expired",relay.dispatch(d,me,op,{"id":u})["state"])
                else:
                    args={"id":u,"text":"late"} if op=="reply" else {"id":u}
                    with self.assertRaisesRegex(relay.Refused,"expired"):relay.dispatch(d,me,op,args)
        with concurrent.futures.ThreadPoolExecutor(len(ops)) as pool:list(pool.map(compete,ops))
        row=self.call("codex","status",id=u)
        self.assertEqual(relay.stamp(self.now),row["expired_at"])
        self.assertIsNone(row["cancelled_at"]);self.assertIsNone(row["replied_at"])
        self.assertEqual("ok",self.db.execute("PRAGMA integrity_check").fetchone()[0])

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
    tools=stdio("codex",req("tools/list"))["result"]["tools"]
    self.assertCountEqual(["offer","inbox","outbox","cancel","reply","status","peers"],[t["name"] for t in tools])
    schemas={t["name"]:t["inputSchema"] for t in tools}
    self.assertNotIn("ttl_seconds",schemas["offer"]["required"])
    self.assertEqual(relay.MAX_TTL,schemas["offer"]["properties"]["ttl_seconds"]["maximum"])
    self.assertEqual(schemas["cancel"],schemas["status"])
    self.assertEqual(schemas["outbox"],schemas["inbox"])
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
    c=val(stdio("codex",operation("offer",to="claude",key="gamma",text="Gamma")))["id"]
    self.assertEqual(c,val(wire_http(self.t["codex"],operation("outbox"))[1])["requests"][0]["id"])
    cancel=operation("cancel",id=c)
    self.assertEqual(401,wire_http("wrong",cancel)[0])
    self.assertTrue(wire_http(self.t["claude"],cancel)[1]["result"]["isError"])
    self.assertEqual(202,wire_http(self.t["codex"],{k:v for k,v in cancel.items() if k!="id"})[0])
    self.assertFalse(val(wire_http(self.t["codex"],cancel)[1])["duplicate"])
    self.assertTrue(val(stdio("codex",cancel))["duplicate"])
    self.assertTrue(stdio("claude",operation("reply",id=c,text="late"))["result"]["isError"])
    self.assertEqual("cancelled",val(stdio("claude",operation("status",id=c)))["state"])
    uid=self.ask("codex","claude","cli")
    path=self.h/"cli.key";path.write_text(self.t["codex"],encoding="ascii")
    r=subprocess.run([sys.executable,relay.__file__,"--home",str(self.h),"call","codex","cancel","--json",json.dumps({"id":uid})],
                     capture_output=True,timeout=5,check=True,env={**os.environ,"AGENT_RELAY_TOKEN_FILE":str(path)})
    self.assertEqual({"id":uid,"closed":True,"duplicate":False},json.loads(r.stdout))
    timed=operation("offer",to="claude",key="wire-ttl",text="timed request",ttl_seconds=3600)
    uid=val(stdio("codex",timed))["id"]
    self.assertEqual(3600,val(wire_http(self.t["claude"],operation("status",id=uid))[1])["ttl_seconds"])
    self.assertTrue(val(wire_http(self.t["codex"],timed)[1])["duplicate"])
    self.assertTrue(wire_http(self.t["codex"],operation("offer",to="claude",key="bad",text="x",ttl_seconds=True))[1]["result"]["isError"])
if __name__=="__main__":unittest.main(verbosity=2)
