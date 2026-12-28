# Configuration

Create a catalog properties file such as `etc/catalog/git.properties`.
The catalog name matches the file name, so `git.properties` creates the `git` catalog:

```properties
connector.name=git
git.url=https://github.com/nineinchnick/trino-git.git
```

Keep credentials out of catalog files by reading them from environment variables, for example `git.password=${ENV:GIT_TOKEN}`.
For GitHub, use a personal access token or fine-grained token as `git.password` and any non-empty `git.username` (such as `x-access-token`).

## Catalog Properties

### Repositories and URL Schemes

| Property                | Description                                                                                                                                                                     | Default     |
|-------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------|
| `git.url`               | URL of the repository exposed as the `default` schema. Must not contain embedded credentials. Previously called `metadata-uri`.                                                 |             |
| `git.repositories`      | Additional repositories as comma-separated `schema=url` pairs. Reserved names `information_schema` and `system` cannot be used.                                                 |             |
| `git.repositories-file` | Path to a JSON file defining named `credentials` profiles and per-repository settings with `${ENV:VAR}` expansion.                                                              |             |
| `git.allowed-schemes`   | Comma-separated list of allowed URL schemes. Add `file` to allow local repositories.                                                                                            | `https,ssh` |

### Authentication and Transport

| Property                           | Description                                                                                                                                  | Default |
|------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------|---------|
| `git.username`                     | Default username for HTTP/HTTPS repositories. Required when `git.password` is set.                                                           |         |
| `git.password`                     | Default password or access token for HTTP/HTTPS repositories. Rejected with non-loopback plaintext `http` URLs.                              |         |
| `git.ssh.private-key-path`         | Path to an SSH private key file for `ssh://` repositories. Cannot be combined with `git.ssh.private-key`.                                    |         |
| `git.ssh.private-key`              | Inline PEM/OpenSSH private key content (for example `${ENV:GIT_SSH_KEY}`) for `ssh://` repositories.                                         |         |
| `git.ssh.passphrase`               | Passphrase for an encrypted SSH private key.                                                                                                 |         |
| `git.ssh.known-hosts-path`         | Path to an OpenSSH `known_hosts` file used to verify SSH server host keys.                                                                   |         |
| `git.ssh.strict-host-key-checking` | Reject SSH connections whose server host key is not matched in `git.ssh.known-hosts-path`. Mismatched or `@revoked` keys are always rejected.| `true`  |
| `git.http.ssl-verify`              | Verify TLS certificates for `https://` repositories.                                                                                         | `true`  |
| `git.http.ssl-truststore-path`     | Path to a JKS or PKCS12 truststore containing custom CA certificates for `https://` repositories.                                            |         |
| `git.http.ssl-truststore-password` | Password for `git.http.ssl-truststore-path`.                                                                                                 |         |
| `git.http.proxy-host`              | Hostname of an HTTP proxy for `http://` and `https://` repositories. Requires `git.http.proxy-port`.                                         |         |
| `git.http.proxy-port`              | Port of the HTTP proxy (`1`-`65535`).                                                                                                        |         |
| `git.http.proxy-username`          | Username for HTTP proxy Basic authentication.                                                                                                |         |
| `git.http.proxy-password`          | Password for HTTP proxy Basic authentication. Requires `git.http.proxy-username`.                                                            |         |

### Storage and Fetching

| Property                   | Description                                                                                                                                                                           | Default                                               |
|----------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------|
| `git.clone-mode`           | Storage mode: `remote_clone` (bare clone in `git.cache-directory`), `local_direct` (read local `file://` repo in place without cloning), or `partial_clone` (requires `git.clone-depth` or `git.filter`). | `remote_clone`                                        |
| `git.clone-depth`          | Maximum commit depth for shallow fetches (minimum `1`).                                                                                                                               |                                                       |
| `git.filter`               | Git partial clone filter spec, such as `blob:none` or `blob:limit=1m`.                                                                                                                |                                                       |
| `git.fetch-refspecs`       | Comma-separated Git refspecs fetched into cached bare clones.                                                                                                                         | `+refs/heads/*:refs/heads/*,+refs/tags/*:refs/tags/*` |
| `git.cache-directory`      | Directory where each node stores `remote_clone` and `partial_clone` clones. Must be a real directory owned by and accessible only by the Trino OS user.                               | `${java.io.tmpdir}/trino-git`                         |
| `git.fetch-interval`       | Minimum time between fetching new commits on every node. Set to `0s` to always fetch.                                                                                                 | `1m`                                                  |
| `git.timeout`              | Network timeout for cloning and fetching repositories.                                                                                                                                | `5m`                                                  |
| `git.registry-file`          | Path to the JSON file persisting dynamically created schemas.                                                                                                                         | `<git.cache-directory>/catalogs/<catalog>-<12-hex-hash>/.trino-repositories.json` |
| `git.shared-managed-storage` | Set `true` only when `git.cache-directory` is on shared storage accessible by all nodes so managed bare repositories can be scheduled on remote workers.                            | `false`                                               |

### Writes and Safety

| Property                            | Description                                                                                                                                                                                  | Default                 |
|-------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------|
| `git.allow-writes`                  | Master catalog switch enabling write operations on repositories that also set `writable=true`, plus dynamic schema DDL.                                                                      | `false`                 |
| `git.writable`                      | Default per-repository writable flag (writes require both `git.allow-writes=true` and `writable=true`). Exposed in `git.system.repositories`.                                                | `false`                 |
| `git.protected-branches`            | Comma-separated branch glob patterns protected from writes and destructive updates (overridable per repository). `*` matches one path segment (`release/*` matches `release/1.0`; use `release/**` for nested segments). | `main,master,release/*` |
| `git.allow-protected-branch-writes` | Allow non-destructive fast-forward writes to branches matching `git.protected-branches`. Deleting or force-updating protected branches remains blocked.                                      | `false`                 |
| `git.allow-force-push`              | Allow non-fast-forward ref updates and force-with-lease pushes when session property `allow_force_update=true`. Always enforces compare-and-swap expected remote OID leases.                 | `false`                 |
| `git.author-email-template`         | Template for default commit author and committer email addresses, supporting `${user}`.                                                                                                      | `${user}@trino.local`   |
| `git.allow-auto-commit-message`     | Generate a default commit message when session property `commit_message` is omitted.                                                                                                         | `false`                 |
| `git.include-query-id-trailer`      | Append a `Trino-Query-Id: <query_id>` trailer to commits created by the connector.                                                                                                           | `true`                  |
| `git.max-write-payload-bytes`       | Maximum total file-content payload size in bytes accepted by a single write (`1kB`-`1GB`). Metadata inputs are bounded separately (max 10,000 changes, 4,096-byte paths, 1 MiB commit messages, 64 additional parents). | `64MB` |

### Governance and Signing

| Property                         | Description                                                                                       | Default  |
|----------------------------------|---------------------------------------------------------------------------------------------------|----------|
| `git.security`                   | Catalog access control mode: `system`, `allow-all`, `read-only`, or `file`.                       | `system` |
| `git.branch-access-control-file` | Path to a JSON file defining per-branch `write`, `force_push`, and `delete` authorization rules.  |          |
| `git.signing-format`             | Commit and annotated-tag signing format: `none` or `ssh`.                                         | `none`   |
| `git.signing-key-path`           | Path to the SSH private key file used to sign commits and tags when `git.signing-format=ssh`.     |          |
| `git.signing-key-passphrase`     | Optional passphrase for `git.signing-key-path`.                                                   |          |
| `git.sign-commits`               | Sign commits created by the connector using `git.signing-format` and `git.signing-key-path`.      | `false`  |
| `git.sign-tags`                  | Sign annotated tags created by the connector using `git.signing-format` and `git.signing-key-path`.| `false` |
| `git.allowed-signers-file`       | Path to an OpenSSH `allowed_signers` file for `git.system.verify_signature()`.                    |          |
| `git.revoked-signers-file`       | Optional path to an OpenSSH KRL revocation file for `git.system.verify_signature()`.              |          |

See [Security, Signing, and Tracing](security.md) for rule formats and signing behavior.

### Performance, Caching, and Limits

| Property                    | Description                                                                                                                                  | Default |
|-----------------------------|----------------------------------------------------------------------------------------------------------------------------------------------|---------|
| `git.commits-per-split`     | Maximum number of commits or selected objects read by one split of `commits`, `commit_stats`, `trees`, `diff_stats`, `diffs`, and filtered `objects`. | `1000`  |
| `git.split-affinity`        | Hint the scheduler to prefer the same worker for splits of a repository to reuse its local clone. Set `false` to spread splits across workers. | `true`  |
| `git.pack-cache-size`       | Total JVM-wide size of the JGit pack window cache (`WindowCacheConfig.packedGitLimit`).                                                      | `64MB`  |
| `git.delta-base-cache-size` | Maximum size of each JGit `WindowCursor` delta base cache (`WindowCacheConfig.deltaBaseCacheLimit`).                                         | `10MB`  |
| `git.pack-window-size`      | Window size for JGit packfile reads, must be a power of 2 (`WindowCacheConfig.packedGitWindowSize`).                                         | `64kB`  |
| `git.max-blob-size`         | Maximum blob size decoded into `objects.text`, `files.contents`, `files.text`, and `notes.contents`.                                         | `10MB`  |
| `git.max-patch-bytes`       | Maximum unified diff patch size in bytes for `diffs.patch` before truncation (`diffs.is_truncated`).                                         | `1MB`   |

## `git.repositories-file` JSON Format

Use `git.repositories-file` to configure multiple repositories with isolated credential profiles and per-repository storage settings (`url`, `credentials`, `mode`, `fetchInterval`, `fetchRefspecs`, `cloneDepth`, `filter`, `writable`, `protectedBranches`).

`${ENV:VAR}` expansion is supported in `url`, `username`, `password`, `allowedUrlPrefixes`, `sshPrivateKeyPath`, `sshPrivateKey`, `sshPassphrase`, `sshKnownHostsPath`, `httpSslTruststorePath`, `httpSslTruststorePassword`, `httpProxyHost`, `httpProxyUsername`, and `httpProxyPassword`.
Unknown or duplicate JSON keys are rejected.
Set `"credentials": "none"` on a repository to force anonymous access instead of inheriting catalog-level credentials.
Named profiles referenced by dynamic `CREATE SCHEMA` statements must declare non-empty `allowedUrlPrefixes`.

```json
{
  "credentials": {
    "github": {
      "username": "x-access-token",
      "password": "${ENV:GITHUB_TOKEN}",
      "allowedUrlPrefixes": ["https://github.com/org/"]
    },
    "corp_ssh": {
      "sshPrivateKeyPath": "/etc/trino/id_ed25519",
      "sshPassphrase": "${ENV:SSH_KEY_PASSPHRASE}",
      "sshKnownHostsPath": "/etc/trino/known_hosts",
      "sshStrictHostKeyChecking": true
    }
  },
  "repositories": {
    "service_a": {
      "url": "https://github.com/org/service-a.git",
      "credentials": "github",
      "mode": "partial_clone",
      "cloneDepth": 50,
      "filter": "blob:limit=1m",
      "fetchInterval": "30s"
    },
    "corp_repo": {
      "url": "ssh://git@git.corp.example/team/repo.git",
      "credentials": "corp_ssh"
    },
    "public_repo": {
      "url": "https://github.com/trinodb/trino.git",
      "credentials": "none"
    }
  }
}
```
