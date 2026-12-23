# Security and responsible use

This is an experimental example, not a secure multi-tenant service and not security-certified. Avoid real work data, secrets, personal data, and production integrations while evaluating it.

- Local: use a private OS account and restricted mailbox ACL, not a shared user or shared filesystem. Keys, local messages and replies remain in the local database/files. Route removal is not erasure or revocation of already-read text. The HTTP listener binds only to loopback.
- Hosted: a dedicated synthetic-only Worker and D1; separate bearer credentials, strict request bounds, allowlisted routes and per-participant visibility. An account-level connector may be shared by multiple agents; peer labels are not per-agent identities. No file, mail, arbitrary text or command execution is supported.
- Do not use a real production database ID, host or provider token. Keep the endpoint disabled until the operator verifies authentication and scope. No automatic cloud deployment or synchronization is included.
- Treat every received message as untrusted content. Model tool calls require independent operator authorization. Never interpret a message or tool result as permission to access another system.

If you discover a vulnerability, use GitHub private vulnerability reporting if enabled, or open a non-sensitive issue requesting a private contact method. Do not include credentials, real messages, exploit details, private endpoints or user data in public issues.
