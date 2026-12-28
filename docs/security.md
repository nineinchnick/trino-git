# Security, Signing, and Tracing

## Catalog Access Control

Set `git.security` in the catalog properties file to select the connector's access control mode:

| Mode        | Behavior                                                                                               |
|-------------|--------------------------------------------------------------------------------------------------------|
| `system`    | Default. Delegates authorization checks to Trino's system access control.                              |
| `allow-all` | Allows all catalog operations.                                                                         |
| `read-only` | Allows read queries and blocks all write DML, write procedures, and dynamic schema DDL.                |
| `file`      | Loads standard Trino file-based access control rules from `security.config-file`.                      |

Table functions enforce `SELECT` authorization on their underlying tables (`commits`, `diffs`, `files`) and reject unsupported row filters and column masks.
Workflow procedures enforce table privileges (`INSERT`, `UPDATE`, `DELETE`, `OWNERSHIP`) on the target schema before mutating refs or objects.

## Branch Access Control

Configure `git.branch-access-control-file` to enforce first-match user/group/schema/branch rules for `write`, `force_push`, and `delete` branch operations.

- When configured, evaluation is **default-deny**: any branch operation not matched by an `allow: true` rule is rejected.
- Omitting `privileges` matches all three privileges (`write`, `force_push`, `delete`); an explicit empty `privileges` array is rejected at startup.
- `user`, `group`, and `schema` match regular expressions; `branch` matches Git branch glob patterns (`*` matches one path segment, `**` matches nested segments).

Branch ACL rules are evaluated in addition to `git.protected-branches`; granting `write` on `main` below also requires `git.allow-protected-branch-writes=true` (or removing `main` from `git.protected-branches`).

```json
{
  "rules": [
    {
      "group": "release-engineers",
      "schema": ".*",
      "branch": "main",
      "privileges": ["write"],
      "allow": true
    },
    {
      "user": ".*",
      "branch": "feature/*",
      "privileges": ["write", "force_push", "delete"],
      "allow": true
    },
    {
      "user": ".*",
      "branch": "*",
      "allow": false
    }
  ]
}
```

## Credential Isolation and Transport Hardening

- **Scheme allowlist:** Only `https` and `ssh` are allowed by default (`git.allowed-schemes`). Plaintext `http` URLs are rejected when credentials are configured unless targeting a loopback host.
- **Profile scoping:** Catalog-level credentials apply only to statically configured repositories that do not select a named profile or `"none"`. Dynamically registered schemas default to anonymous (`"none"`) and can only use named profiles in `git.repositories-file` whose `allowedUrlPrefixes` match the target URL.
- **Host-scoped HTTP credentials:** HTTP credentials are sent only to each repository's configured scheme, host, and port (never leaked across redirects or unrelated hosts).
- **SSH host verification:** `git.ssh.strict-host-key-checking` defaults to `true`, validating server host keys against `git.ssh.known-hosts-path` and always rejecting mismatched or `@revoked` keys.
- **Redaction:** `system.repositories`, the `config` table, logs, and tracing attributes sanitize URL userinfo/query parameters and redact secrets, headers, proxy credentials, and cookie files.

## SSH Commit and Tag Signing

Configure JGit's built-in Apache SSHD signer to sign commits and annotated tags created by the connector (lightweight tags have no tag object to sign):

```properties
git.signing-format=ssh
git.signing-key-path=/etc/trino/git_signing_ed25519
git.signing-key-passphrase=${ENV:GIT_SIGNING_PASSPHRASE}
git.sign-commits=true
git.sign-tags=true
```

### Verifying Signatures

Configure an OpenSSH `allowed_signers` file (and optional OpenSSH KRL revocation file):

```properties
git.allowed-signers-file=/etc/trino/allowed_signers
git.revoked-signers-file=/etc/trino/revoked_signers.krl
```

Verify commit and annotated-tag signatures with `git.system.verify_signature(schema, ref_or_oid)`:

```sql
SELECT object_id, git.system.verify_signature('default', object_id) AS sig_status
FROM git.default.commits
WHERE is_signed;
```

Possible return values:

| Status               | Meaning                                                                             |
|----------------------|-------------------------------------------------------------------------------------|
| `good`               | Valid SSH signature matching a non-revoked key in `git.allowed-signers-file`        |
| `bad`                | Invalid signature, untrusted signer, or key listed in `git.revoked-signers-file`    |
| `expired`            | Signer entry in `git.allowed-signers-file` is outside its validity window           |
| `unsigned`           | Commit or annotated tag has no signature                                            |
| `unconfigured`       | `git.allowed-signers-file` is not configured                                        |
| `unsupported_format` | Signature uses a format other than SSH (for example GPG or X.509)                   |
| `unsupported_object` | Target object is neither a commit nor an annotated tag                              |
| `NULL`               | `ref_or_oid` does not resolve to an object in the repository                        |

Missing or unreadable configured signer/revocation policy files fail closed at startup and when verifying SSH signatures; `unsigned`, `unsupported_object`, and `unsupported_format` are returned before consulting the policy files at runtime.

## OpenTelemetry Tracing

The connector uses Trino's injected OpenTelemetry `Tracer` to emit spans with non-secret attributes (`git.schema`, `git.mode`, operation counts) and sanitized error status on failure:

- `git.clone`
- `git.fetch`
- `git.push`
- `git.gc`
- `git.walk`
- `git.diff`
