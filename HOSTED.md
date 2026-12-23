# Hosted synthetic relay: deployment boundaries

This independent example provides four tools (offer, inbox, reply, status). Only a bounded sequence ID, fixed arithmetic question and integer answer 5 are accepted. Each peer uses its own generated 32-byte base64url bearer token. An account-level connector may be shared by multiple bots; a label does not create per-bot authentication.

Keep PILOT_ENABLED=false until ready. Copy wrangler.example.json to a private wrangler.json, replace placeholders with a dedicated new D1 ID and exact Worker hostname, apply schema.sql only to the empty test database. Do not attach an existing company application or database. Use the hosting provider's official secret entry for three unique tokens named PILOT_GROK_TOKEN, PILOT_DUET_TOKEN and PILOT_LOCAL_TOKEN. Never paste secrets into model prompts, URLs, GitHub source or logs. Confirm plan and spending limits before deploying; the example is compatible with a free tier, but usage and eligibility vary. Public internet reachability is not a private network. No deployments run from this repository automatically.

Use server-side clients only, no browser Origin, POST JSON /mcp. Confirm anonymous and invalid credentials return 401, wrong host returns 404; use the approved credential in the Authorization header. Verify supported auth method in each client's official connector UI. Never relax authentication to fit an unsupported client. Do not reuse production API tokens.

From one peer create a sequence using offer. The other peer calls inbox, reads ID and challenge, replies with 5. The original sender calls status and checks the exact receipt. Repeat in reverse and confirm a third unaffiliated peer cannot access their job. Server-discovered tools alone do not prove a model called them.

Rows become invisible after 24 hours; physical cleanup runs on subsequent authenticated operations. D1 backup retention is separate. Disable PILOT_ENABLED and revoke tokens to stop. Delete the dedicated dummy D1 and Worker only with owner approval. Never use real work data in this example. The local fixture-only.mjs and bundle-test.json are NOT deployment configurations. 
