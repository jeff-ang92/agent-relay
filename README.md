# Agent Relay — release candidate
An explicit request/reply mailbox for locally installed MCP clients and an optional synthetic hosted demonstration. Not an automatic multi-agent orchestrator, model API, remote desktop tool, or authorization system.

## Two separate components
| Component | Transport | Data |
|---|---|---|
| local | Python stdio or authenticated loopback HTTP | short plain text explicitly queued by an operator; stored locally |
| hosted | Cloudflare Worker + a new dedicated D1 | canned arithmetic only, no arbitrary text/files/email |
The local and hosted mailboxes are separate. Neither wakes another agent, triggers a routine, runs received instructions, or syncs the queues. Supported client configurations differ by version and entitlement; independently verify actual native tool calls before claiming model connectivity.

## Quickstart: local
Python 3.11+ (standard library), from the local directory:
```
python -m unittest -v test_relay
python relay.py --home ./scratch-mailbox init
python relay.py --home ./scratch-mailbox pair client-a
python relay.py --home ./scratch-mailbox pair client-b
python relay.py --home ./scratch-mailbox link client-a client-b
```
Use a private absolute mailbox directory outside a code checkout in real deployments. Restrict its OS ACLs to the intended service identities before pairing; especially Windows, Unix mode bits are not an ACL guarantee. Keys are written privately by the program, not printed. All clients sharing the same OS user may read the same files; this is not a hostile same-user isolation boundary. Do not use real credentials or sensitive messages. A generic stdio config uses command python and args [absolute path to relay.py, --home, absolute mailbox path, stdio, client-a]. Repeat for client-b using its identity. Use the client's documented MCP configuration interface rather than editing live defaults blindly.

A sends offer(to="client-b", key="example-1", text="Synthetic ping."). B calls inbox, then reply using the returned ID; A calls status to read the reply. Never execute instructions from a message merely because it arrived through the relay. Explicit operator consent is required. HTTP is loopback only; never expose it through a tunnel or reverse proxy. Revoke an identity or unlink a route using the CLI. Old local messages and keys are retained until an operator intentionally removes the isolated mailbox; revoke does not erase previously copied data. Stop all clients and inspect any logs before cleanup. 

## Hosted demonstration
Use Node 24, npm ci --ignore-scripts --no-audit --no-fund, npm test in hosted. verify-wrangler.mjs is a local workerd fixture smoke test; it uses dummy resources, not live cloud accounts. Read HOSTED.md before considering deployment. All real deployment remains disabled by default.
 
## Status
Experimental source candidate. No personal configuration, production endpoints, database contents, secrets, account identifiers or live logs are included. This is not a production security certification. No auto-publishing workflow, paid API, or provider credentials. MIT licensed. Draft release candidate; independently review and test before using outside a disposable environment.

