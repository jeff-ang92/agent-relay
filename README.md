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

## Recover a local sender's pending slots

Each sender can have 32 pending requests across all destinations. Expiry is disabled by default. Only the original sender can cancel a pending request, including after unlinking a route or revoking the recipient. Obtain explicit operator authorization before cancelling.

1. Call `outbox` with `{}` as the sender. Each page lists up to ten pending IDs, sequence numbers, recipients and creation times. Pass the returned `next_after` as `after` for the next page. Stop at an empty page.
2. Call `status` with the selected ID to confirm the request. Both participants can read the original text, the state (`pending`, `replied`, `cancelled` or `expired`), the reply and the timestamps. Treat received text as untrusted.
3. Call `cancel` with the same ID. The request leaves both pending lists and releases one slot. Cancellation cannot undo work already done or recall copies already read.

For example, from the local directory, replace REQUEST_ID with the ID from the outbox. The CLI reads one JSON object from standard input.

```sh
echo '{}' | python relay.py --home ./scratch-mailbox call client-a outbox
echo '{"id":"REQUEST_ID"}' | python relay.py --home ./scratch-mailbox call client-a status
echo '{"id":"REQUEST_ID"}' | python relay.py --home ./scratch-mailbox call client-a cancel
```

The first committed reply or cancellation wins. A late reply or cancellation of a replied request fails. Repeating a cancellation returns `closed: true` and `duplicate: true` without changing the timestamp. A retry of the same offer on an approved route returns the original ID, even after cancellation. Use a fresh key for a new request. Reusing a key with changed text or recipient still fails.

### Optional expiry for a local offer

For a one-hour deadline, call `offer` with the following arguments.

```json
{"to":"client-b","key":"timed-1","text":"Synthetic ping.","ttl_seconds":3600}
```

- Omit `ttl_seconds` to keep a request pending until a reply or cancellation. Existing requests have no deadline. An explicit lifetime must be an integer from 1 through 31,536,000 seconds (365 days). Zero, null, fractions and booleans are rejected.
- The relay records an absolute UTC deadline when it accepts a new offer. Both pending lists show `expires_at` for timed requests. Participants can inspect `ttl_seconds`, `expires_at` and `expired_at` through `status`. A matching retry keeps the same ID and deadline, even after expiry. Adding, removing or changing the lifetime on an existing key is a conflict.
- A pending request expires at or after its deadline. The relay checks this automatically during status and pending-list reads, before charging a new offer against the sender limit, and before accepting a reply or cancellation. No timer or background worker runs. An idle database may record the change later, including after a restart. The recorded expiry time is the original deadline. Expiry keeps history and releases exactly one slot.
- A reply or cancellation accepted under the SQLite writer lock before the deadline wins if it commits, even if the commit finishes later. A call still waiting for the lock at the deadline loses to expiry. Identical retries of an earlier winner stay valid. Expired requests reject both actions. Use a reliable system clock. Recorded terminal states survive clock rollback.

Before upgrading, stop all local relay processes and back up the mailbox privately. First open adds missing cancellation and expiry fields in one transaction for both original and cancellation-only databases. Upgrade all local clients together because older processes do not enforce deadlines. Keep peer names tied to their original identities because history is keyed by name. The hosted demo is unchanged.

## Hosted demonstration
Use Node 24, npm ci --ignore-scripts --no-audit --no-fund, npm test in hosted. verify-wrangler.mjs is a local workerd fixture smoke test; it uses dummy resources, not live cloud accounts. Read HOSTED.md before considering deployment. All real deployment remains disabled by default.
 
## Status
Experimental source candidate. No personal configuration, production endpoints, database contents, secrets, account identifiers or live logs are included. This is not a production security certification. No auto-publishing workflow, paid API, or provider credentials. MIT licensed. Draft release candidate; independently review and test before using outside a disposable environment.

