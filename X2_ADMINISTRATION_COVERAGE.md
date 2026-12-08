# X2 Administration and IAM coverage

Coverage target: the local X2 `x2-node` release **1.0.373** (`.qa-official-x2/release-1.0.373`). The route and control inventory below was read from that release's embedded UI bundle on 2026-11-26. This is a **test-case catalog**, not a claim that the cases pass. Run state-changing cases only in an isolated X2 deployment with disposable accounts, buckets, nodes, and keys.

The current Python suite covers S3 APIs and a few access-key restrictions. It does not exercise the X2 Administration UI. Each question below requires a UI assertion **and** a backend or second-session assertion; a success toast alone is insufficient.

## UI inventory in this release

| Area | Functional navigation found in the embedded UI |
| --- | --- |
| Identity and access | Accounts, Access Keys, Policies, Users, Groups, Roles, Roles Anywhere, Infra/System Administrators, My Profile, Security, MCP Connections. |
| Administration | Nodes, Maintenance, Settings, Logs, Replication Dashboard, Admin Replication. Visibility depends on role and deployment mode. |
| Maintenance | Bucket, Account, Server Decommission (cluster mode), Healing, Software Updates. |
| Monitoring | Server, Health Monitoring, Drives. |
| Settings | Endpoints & Network, Encryption & KMS, MCP Connections, Compression, Rate Limits, Availability & Protection, Audit, Privacy & Data Sharing, Metadata, Object Scanner, Runtime & Recovery, Licenses. |

The router also contains sample routes for additional monitoring, identity, support, and advanced-admin pages. Those are listed separately at the end so a placeholder is not mistaken for a working feature.

## Test fixtures and result rules

Use two storage accounts (`qa-alpha`, `qa-beta`), an administrator, a read-only operator, a normal user, a disabled user, a managed policy, a group, a role, a Roles Anywhere profile, two disposable buckets, and two nodes with test drives. Give resources a unique run prefix. Record the release, deployment mode (standalone/cluster), account, principal, request ID, response code, and cleanup result for every failure.

Example managed policy for the access checks (replace the bucket name):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Sid": "ReadProbe", "Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": ["arn:aws:s3:::qa-alpha-bucket"]},
    {"Sid": "ReadObjects", "Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::qa-alpha-bucket/*"]},
    {"Sid": "NoDelete", "Effect": "Deny", "Action": ["s3:DeleteObject"], "Resource": ["arn:aws:s3:::qa-alpha-bucket/*"]}
  ]
}
```

For effective-access tests, use a separate user or assumed-role session. Confirm `LIST` and `GET` succeed while `DELETE` receives `403 AccessDenied` and the object still exists. Repeat with a full-permission key to prove an explicit deny overrides a grant. Test account isolation with `qa-beta`, and verify that detaching the policy changes the result. A stored policy document is not proof of enforcement.

## IAM and account management

### Accounts and account context (`/account`)

| ID | Question and example | Expected evidence |
| --- | --- | --- |
| ACC-01 | Can an operator select `qa-alpha` and see only its users, groups, roles, policies, and keys? Switch to `qa-beta`. | Lists and counts change to the selected account; no stale rows from the previous account. |
| ACC-02 | Can a user open an account-scoped URL from another account directly? | Server denies access; the UI does not reveal names or identifiers. |
| ACC-03 | Does a failed account switch leave the prior context intact? | Clear error, no partial data or mutation in either account. |
| ACC-04 | Do disabled and deleted accounts disappear from selection and reject new sessions? | Status and API behavior agree; existing sessions are invalidated as specified. |
| ACC-05 | Do account-level Users, Groups, and Policies shortcuts open the correct scoped pages? | Destination, account selector, and breadcrumb agree. |

### Users (`/users`)

The release exposes name, email, password, active/inactive status, groups, managed and inline policies, MFA reset, and password update.

| ID | Question and example | Expected evidence |
| --- | --- | --- |
| USR-01 | Create `qa-reader` with required name, valid email, and password. | One user appears in the correct account and can sign in only if marked active. |
| USR-02 | Submit blank username, malformed email, short password, and mismatched confirmation separately. | Field-level errors; no user is created. |
| USR-03 | Create a duplicate username in the same account, then the same name in another account. | Same-account duplicate is rejected; cross-account behavior matches the account-namespace rule. |
| USR-04 | Edit first/last name and optional email, then refresh. | Persisted fields and audit entry match the edit. |
| USR-05 | Disable a user with an active session and an access key. | New sign-in and API behavior follow the disabled-user rule; existing-session behavior is checked explicitly. |
| USR-06 | Re-enable that user. | Only intended access returns; no old policy or group assignment is lost. |
| USR-07 | Add/remove two groups and two managed policies. | Detail panel and effective access reflect the new union plus any explicit deny. |
| USR-08 | Add, edit, and remove an inline policy. | Document persists on refresh; invalid JSON, action, and ARN are rejected. |
| USR-09 | Update password with a weak value, mismatch, then valid value. | Invalid values do not change the password; old login fails after valid update. |
| USR-10 | Reset one MFA device, then all devices. | Confirmation states the impact; device list and next-login challenge match the result. |
| USR-11 | Delete a user that still owns keys, policies, or sessions. | Dependencies are shown or handled according to product rules; no orphaned credential retains access. |
| USR-12 | Search, filter, sort, change columns, and reload. | Results and counts remain correct; selection does not silently move to another account. |

### Groups (`/groups`)

| ID | Question and example | Expected evidence |
| --- | --- | --- |
| GRP-01 | Create `qa-auditors` with a description; repeat the name. | First creation persists, duplicate is rejected without a second row. |
| GRP-02 | Add and remove `qa-reader` and another user. | Membership list, user detail, and effective access agree. |
| GRP-03 | Attach and detach a read policy and a deny policy. | Members gain and lose the expected S3 actions; explicit deny wins. |
| GRP-04 | Edit name/description and refresh. | Changes persist without losing members or policies. |
| GRP-05 | Open built-in group details and try to edit or delete it. | Protected group remains unchanged; UI and API enforce the same rule. |
| GRP-06 | Delete a group with users or policies attached, then remove dependencies. | Dependency behavior is clear; no dangling membership remains after successful deletion. |
| GRP-07 | Bulk-select and delete groups across pages/filters. | Only selected eligible groups are deleted; failures are reported per group. |
| GRP-08 | Search policies/users inside the group editor, including no-match terms. | The correct account-scoped options and empty state appear. |

### Managed policies (`/policies`)

The UI has JSON and visual editors, action/resource selection, optional source-IP conditions, versions, a default version, and attachment views.

| ID | Question and example | Expected evidence |
| --- | --- | --- |
| POL-01 | Create `qa-read-bucket` from the example JSON. | Policy ARN and document are stored in `qa-alpha`; read/list actions work for an attached principal. |
| POL-02 | Build the same policy in Visual mode and switch to JSON and back. | Action, resource, effect, and condition survive both conversions. |
| POL-03 | Submit malformed JSON, missing `Statement`, invalid action, and wrong resource type. | Each invalid policy is rejected; the prior version remains the default. |
| POL-04 | Enter one bucket ARN and one object ARN for appropriate actions. | Only the corresponding resource scope is effective. |
| POL-05 | Enter an IP/CIDR request condition; test an allowed and a disallowed source. | Access follows the condition and logs identify the decision. |
| POL-06 | Edit a policy and save. | A new version is created and becomes default; prior versions remain readable. |
| POL-07 | Switch default version and delete a non-default version. | Effective access changes with the default; protected/default version deletion is rejected. |
| POL-08 | Reach the service's version limit. | Clear validation or pruning path; no silent overwrite of an older version. |
| POL-09 | Attach policy to a user, group, and role, then inspect attached identities. | All three references and effective access agree. |
| POL-10 | Delete an attached policy, then detach it and retry. | Dependency handling is explicit; no broken references or unintended access remain. |
| POL-11 | Put an explicit `Deny s3:DeleteObject` next to a full-access grant. | `DELETE` is denied and object remains; PUT, GET, and LIST remain allowed. |
| POL-12 | Try policy creation/edit with a read-only operator and a different account. | Mutation denied by backend; no document content leaks across accounts. |

### Roles and trust (`/roles`)

| ID | Question and example | Expected evidence |
| --- | --- | --- |
| ROL-01 | Create `qa-backup-role` with a valid trust policy and one managed permission policy. | Role ARN, trust, policy attachment, and account are correct after refresh. |
| ROL-02 | Try an empty name, duplicate name, malformed trust JSON, and unsupported principal. | Specific validation; no partial role or attachment. |
| ROL-03 | Attach an existing managed policy and create an inline policy. | Role detail shows both; assumed session gets only intended permissions. |
| ROL-04 | Set a permissions boundary below an attached policy's grant. | Assumed session cannot exceed the boundary. |
| ROL-05 | Edit trust to remove one principal while retaining another. | Removed principal can no longer assume; remaining principal can. |
| ROL-06 | Create a role without an optional boundary, then add/remove one. | Both paths persist; effective access changes as expected. |
| ROL-07 | Test minimum/maximum session duration and an expired session. | Invalid duration rejected; expired credentials stop working. |
| ROL-08 | Delete a role with active sessions or references. | Dependency/active-session behavior is explicit; no new assumption succeeds after deletion. |
| ROL-09 | Search, filter, sort, bulk-select, and inspect role details. | Counts and selected roles match the current account and filter. |

### Roles Anywhere (`/roles-anywhere`)

The release exposes Trusted Anchors, Profiles, Attached Certificates, and Production Workloads.

| ID | Question and example | Expected evidence |
| --- | --- | --- |
| RAA-01 | Create an X2-managed CA and import an external trust anchor. | Type, signing/trust capability, status, expiry, and certificate chain are correct. |
| RAA-02 | Import invalid, expired, or wrong-chain CA material. | Rejected without creating an anchor or storing a private key. |
| RAA-03 | Create a profile allowing one IAM role, a session policy, and a bounded duration. | Profile ARN, allowed role, and duration persist; other roles cannot be assumed. |
| RAA-04 | Issue a certificate with generated key and with CSR input. | Certificate subject, issuer, serial, validity, and downloadable bundle match; private key is shown only when generated. |
| RAA-05 | Use the certificate to obtain temporary credentials and run one allowed and one denied S3 action. | Trust, role policy, session policy, and duration are all enforced. |
| RAA-06 | Revoke, renew, reissue, and replace certificates. | Revoked credential cannot start a new session; history and status update. |
| RAA-07 | Import, download, and delete a CRL; test a malformed or stale CRL. | Revocation state and next-update validation are consistent. |
| RAA-08 | Rotate a signing key, then test old/new chain handling. | Existing certificates follow the stated migration rule; new certificates use the new key. |
| RAA-09 | Delete an anchor or profile while certificates/workloads depend on it. | Clear dependency handling and no orphaned authorization. |
| RAA-10 | Open setup instructions and export trust policy JSON. | Commands, ARN, endpoint, and file names are correct for the selected anchor/profile and contain no secret in logs. |

### Access keys, administrators, and account security

| ID | Question and example | Expected evidence |
| --- | --- | --- |
| KEY-01 | Create a key for `qa-reader`. | Access key ID, S3 endpoint/region, and CA details are correct; secret appears only once. |
| KEY-02 | Reload or reopen the key panel. | Existing secret is never displayed again; new key can be used for only granted actions. |
| KEY-03 | Delete/revoke the key and retry an S3 request. | Authentication fails; audit event and key list reflect revocation. |
| KEY-04 | Create a key under `qa-alpha`, then try `qa-beta` resources. | No cross-account access absent an explicit valid grant. |
| ADM-01 | Create an Infra Admin and choose active/inactive state. | Protected group membership and visible rights match the chosen state. |
| ADM-02 | Attempt to alter a protected administrator/group through an ordinary IAM editor. | Backend rejects the change; system administrator access cannot be forged via an editable policy. |
| ADM-03 | Test a read-only operator on IAM and System Configuration routes, including direct URL/API calls. | Read-only pages load where allowed; writes return authorization errors and no state changes. |
| ADM-04 | Disable/delete an administrator or update their password. | Confirmation, active sessions, last-admin protection, and audit trail follow product rules. |
| ADM-05 | Change account security or MFA settings, then test login and recovery. | New policy is enforced; a failed save leaves the old setting intact. |

## Administration: Nodes, Maintenance, Settings, Monitoring

### Nodes (`/monitoring/servers`) and drive controls

| ID | Question and example | Expected evidence |
| --- | --- | --- |
| NOD-01 | Install a node with unique name, reachable private IP, and mesh port. | Preflight passes, join link expires as shown, node appears once and reaches healthy state. |
| NOD-02 | Try duplicate name/IP, unreachable address, wrong port, and expired join link. | Clear failure; no ghost node or reservation. |
| NOD-03 | Change a node IP after confirming reachability. | Stable node ID, new mesh endpoint, migration progress, and cluster connectivity. |
| NOD-04 | Change a drive's role or mount assignment while a job is pending or in read-only recovery. | Unsafe action blocked; existing placement and data remain valid. |
| NOD-05 | Disable object-data or metadata writes at node and disk scope. | Effective gate follows documented precedence; PUT/DELETE behavior and monitoring state agree. |
| NOD-06 | Restore write gates. | Writes resume only for intended scope; audit record identifies operator and change. |

### Maintenance (`/maintenance`, `/maintenance/updates`)

The real Maintenance navigation contains **Bucket**, **Account**, **Server Decommission** (cluster mode), **Healing**, and **Software Updates**. The separate `/admin/maintenance` route is a sample placeholder.

| ID | Question and example | Expected evidence |
| --- | --- | --- |
| MNT-01 | Preview a disposable bucket purge. | Correct bucket, account, region, object count, bytes, and affected keys; no deletion during preview. |
| MNT-02 | Cancel a purge, submit wrong confirmation text, then confirm exact name. | Only the final valid confirmation starts a job; progress and final absence are verified. |
| MNT-03 | Purge an account with users, groups, policies, keys, and buckets. | Dependency counts are accurate; no surviving credential or resource after a completed disposable test. |
| MNT-04 | Start server decommission with insufficient placement capacity. | Preflight blocks the job with actionable findings; node remains active. |
| MNT-05 | Run decommission on a disposable cluster node. | New writes drain, shards/metadata migrate, progress and completion match actual placement. |
| MNT-06 | Inject an object failure; inspect retry, abort, and skip paths. | Retry is safe; abort keeps the node; skip shows explicit data-loss impact and requires authorization. |
| MNT-07 | Filter drives by `Healing Required`, inspect blocked reason and dry-run findings. | Count, per-drive state, and explanation agree with health/placement data. |
| MNT-08 | Start, stop, and restart healing on a test drive. | Progress/history, repaired/failed counts, and final drive state agree; restart retains prior attempt history. |
| MNT-09 | Test healing when a drive is unavailable or cannot heal. | Start action disabled or rejected with a reason; no false healthy status. |
| MNT-10 | Inspect a failed healing attempt and retry after fixing the cause. | Failure detail and cursor are retained; successful retry clears the required state. |
| MNT-11 | Plan a manual software update, pause/resume, then continue remaining nodes. | Installed versions and per-node status match the rollout; no automatic install occurs. |
| MNT-12 | Interrupt or fail an update and use manual recovery. | Failed node is visible; healthy nodes and data access remain intact. |

### System Configuration (`/admin/*`)

These are the **actual Settings navigation options** in this release. Validate each setting with save/reload, a negative input, permission denial, a direct API or runtime observation, and audit evidence.

| Page/route | Concrete questions and examples |
| --- | --- |
| Endpoints & Network `/admin/endpoints` | Can the S3/API and mesh endpoints be changed without losing reachability? Does a duplicate port or invalid host fail preflight and preserve the old endpoint? Do TLS/certificate and advertised-address values match the active listener after reload? |
| Encryption & KMS `/admin/encryption-settings` | Does an approved key/provider change affect only the intended scope? Are missing keys, unreachable KMS, and failed rollout handled without losing old decryption access? Are key mappings and recovery state visible and auditable? |
| MCP Connections `/admin/mcp-connections` | Can an authorized admin configure and revoke a connection? Are scopes minimal, credentials masked, and unauthorized tools denied after revocation? |
| Compression `/admin/compression` | Does enabling/disabling compression change stored-size metrics while GET bytes remain identical? Are unsupported algorithms and ineligible objects handled clearly? |
| Rate Limits `/admin/throttling` | Set node, user, and bucket request/concurrency/bandwidth limits. Do combined limits enforce the strictest applicable cap and recover after queue TTL? Reject negative, zero where disallowed, and over-limit values. |
| Availability & Protection `/admin/fault-tolerance`, `/admin/placement-policy` | Test replication vs erasure coding, object-size range, minimum servers, max drives/server, tolerated node failures, and below-default override acknowledgement. Reject impossible layouts; verify actual shard placement and read/write quorum. |
| Audit `/admin/audit` | Does changing audit retention/targets preserve required events? Can only authorized admins modify it? Are identity, policy, key, and maintenance actions traceable without leaking secrets? |
| Privacy & Data Sharing `/admin/privacy-data-sharing` | Does an opt-in/out save persist and affect only the documented outbound data? Do unauthorized changes fail; do logs and exports respect the setting? |
| Metadata `/admin/metadata` | Are health indicators backed by current metadata state? Test degraded quorum, recovery, stale snapshot, and validation errors; require a safe rollback for changed settings. |
| Object Scanner `/admin/scanner` | Start/schedule/cancel a scan on disposable data; check progress, overdue state, findings, and rerun behavior. A failed scan must not be reported as healthy. |
| Runtime & Recovery `/admin/advanced-runtime` | Change a bounded runtime option and verify effective value after reload/restart. Reject unsafe limits; test read-only recovery mode, rollback, and administrator-only access. |
| Licenses `/admin/license` | Check valid, expiring, expired, and invalid license states. UI capabilities and backend authorization must agree; no secret license material appears in logs. |

### Monitoring and logs

The real secondary navigation is **Server**, **Health Monitoring**, and **Drives**. The primary Administration navigation also links to **Logs** (`/infra/logs`) and **Replication Dashboard** (`/replication`).

| ID | Question and example | Expected evidence |
| --- | --- | --- |
| MON-01 | Compare server count, status, version, uptime, capacity, and last-seen time with node API/cluster state. | No stale node or fabricated zero for unavailable telemetry. |
| MON-02 | Filter server rows by region/status/health and search by name or ID. | Correct rows/counts; direct detail URL respects permissions. |
| MON-03 | Disable a service or break a node in an isolated cluster. | Health moves through warning/error/unavailable with a useful reason and recovers correctly. |
| MON-04 | Compare drive SMART/IO, utilization, temperature, error/bitrot, role, mount, and healing state with node data. | Values and units are correct; missing metrics show unavailable, not zero. |
| MON-05 | Use drive filters for object data/system volume, risk, state, and healing required. | Counts and details agree with Maintenance > Healing. |
| MON-06 | Inspect live metrics over several refreshes. | Timestamp advances at the stated interval; no duplicate/stale points or misleading spikes. |
| MON-07 | Search/export/tail activity or infrastructure logs after IAM, key, and maintenance actions. | Actor, action, account, target, result, and request ID are present; credentials are redacted. |
| MON-08 | Compare replication dashboard lag, errors, and queue with actual replication state. | Failure/retry/completion transitions match destination objects. |
| MON-09 | Open monitoring/logging routes with a non-admin or wrong-account user. | Restricted telemetry and account data are denied by the backend. |

## Cross-page questions

| ID | Question and example | Expected evidence |
| --- | --- | --- |
| X-01 | Can a user bypass a hidden or disabled control via direct URL or API call? | Backend denies the mutation. |
| X-02 | Does an IAM change take effect in existing, new, and expired sessions at the documented point? | No unexplained privilege window. |
| X-03 | Can two admins edit the same user, policy, role, or setting concurrently? | Conflict/version behavior prevents a silent lost update. |
| X-04 | What happens if a save times out but succeeds server-side? | Refresh shows true state; retry does not duplicate resources. |
| X-05 | Do list search, filters, sort, pagination, column selection, and bulk actions work with 0, 1, and many rows? | Counts and selected IDs remain correct across pages. |
| X-06 | Are secrets, certificate private keys, session tokens, and passwords omitted from UI history, URLs, downloads not explicitly requested, telemetry, and audit logs? | No sensitive value is exposed after its intended one-time display. |
| X-07 | Does an account switch clear cached details, pending selections, and open editors? | No cross-account mutation or stale data leak. |
| X-08 | Do keyboard navigation, focus, labels, validation messages, and confirmation dialogs work without a mouse? | Accessible names/state and focus order match visible controls. |
| X-09 | Do standalone, clustered, and read-only recovery deployments show only applicable controls? | Unsupported actions are hidden or rejected by the backend. |
| X-10 | Does every destructive workflow show target, impact, dependencies, and exact confirmation before execution? | Cancel is safe; completed state is checked independently. |

## Routes that are placeholders in 1.0.373

The embedded router maps the following to a shared sample/placeholder component. Cover **navigation, title, access guard, and honest placeholder labeling** only; do not mark sample buttons or data as real backend functionality:

- `monitoring/tables`, `monitoring/network`, `monitoring/drives/:id`, `monitoring/pools`, `monitoring/erasure-sets`, `monitoring/erasure-sets/:id`, `monitoring/audit-logs`, `monitoring/api-logs`, `monitoring/error-logs`, `monitoring/alerts`, `monitoring/buckets/:id`.
- `access/anonymous`, `access/openid`, `access/ldap`, `account/access-keys`.
- `admin/cordon`, `admin/decommission`, `admin/rebalance`, `admin/tls-certificates`, `admin/settings`, `admin/maintenance`, `admin/import-export`.
- `support/*` sample diagnostic pages, and `bucket-settings/*` sample control pages in the route inventory.

Promote a placeholder route to functional coverage only after a release replaces the sample component and its backend behavior has been verified.

## Suggested execution order

1. **P0 access control:** USR-05, GRP-03, POL-09/11/12, ROL-04/05, RAA-05/06, KEY-02/03, ADM-02/03, X-01/02/06/07.
2. **P0 destructive and recovery:** MNT-01 through MNT-10, NOD-04/05, encryption/KMS, availability, metadata, runtime recovery, X-10.
3. **P1 CRUD and observability:** remaining IAM, settings, monitoring, logs, and update cases.

For each failed case, keep a minimal reproduction with the input document, actor permissions, request ID, actual response, expected response, and evidence that cleanup completed. Never store live credentials or private keys in the report.
