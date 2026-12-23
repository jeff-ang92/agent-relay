# Verification (synthetic)
- Local Python suite: 9/9 passed on Windows.
- Hosted Node.js/SQLite suite: 14/14 passed with locked dependencies.
- Bundled local workerd + D1: anonymous 401; authenticated tool list 4; two directional request/reply linked receipts; two completed rows.
- Pre-publication audit identified GHSA-mrhx-c7xc-m3w5 in Zod <4.6.6. Updated the exact pinned dependency from 4.3.6 to 4.6.7 and regenerated lockfile. Reran 23 tests and bundled smoke; all passed. npm audit --omit=dev then reported zero known runtime advisories.
- Source scan: no actual private host, deployment IDs, home paths, credentials, logs, company data or private configuration in the allowlisted release files. Runtime dependencies are not committed.
- No live model calls or production changes made by this release build. This is not a full penetration test, formal security certification, or guarantee against future vulnerabilities.
