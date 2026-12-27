Trino git Connector
===================

[![Build Status](https://github.com/nineinchnick/trino-git/actions/workflows/release.yaml/badge.svg)](https://github.com/nineinchnick/trino-git/actions/workflows/release.yaml)

This is a [Trino](https://trino.io/) connector to access git repos. Please keep in mind that this is not production ready and it was created for tests.

# Quick Start

To run a Docker container with the connector and the latest release, run the following:

```bash
VERSION=$(curl -fsSL https://api.github.com/repos/nineinchnick/trino-git/releases/latest | sed -n 's/.*"tag_name": *"v\([^"]*\)".*/\1/p')
docker run \
  -d \
  --name trino-git \
  -e REPO_URL=https://github.com/nineinchnick/trino-rest.git \
  -p 8080:8080 \
  nineinchnick/trino-git:$VERSION
```

The image has a `git` catalog that reads the repo from `REPO_URL`.
Then connect to it with the Trino CLI that is included in the image:

```bash
docker exec -it trino-git trino --catalog git --schema default
```

You can also use any other SQL client to connect to Trino running at http://localhost:8080.

# Usage

Download the ZIP package of the [latest release](https://github.com/nineinchnick/trino-git/releases/latest),
unzip it, and copy the `trino-git-<version>` directory as `plugin/git` on every node in your Trino cluster:

```bash
VERSION=$(curl -fsSL https://api.github.com/repos/nineinchnick/trino-git/releases/latest | sed -n 's/.*"tag_name": *"v\([^"]*\)".*/\1/p')
curl -fsSLO https://github.com/nineinchnick/trino-git/releases/download/v$VERSION/trino-git-$VERSION.zip
unzip trino-git-$VERSION.zip
cp -r trino-git-$VERSION ${TRINO_HOME}/plugin/git
```

Create a catalog properties file, for example `etc/catalog/git.properties`, that points to a remote repo.
The catalog name is the file name, so this file creates the `git` catalog.
You can also use a `file://` URL to a local repo if it exists on every node and `git.allowed-schemes` includes `file`.

```
connector.name=git
git.url=https://github.com/nineinchnick/trino-git.git
```

The catalog supports these properties:

| Property                        | Description                                                                                                                                                                     | Default                                               |
|---------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------|
| `git.url`                       | URL of the repository, available as the `default` schema. Must not contain credentials. Previously called `metadata-uri`.                                                       |                                                       |
| `git.repositories`              | More repositories, as comma separated `schema=url` pairs, each available as a schema with the same tables. Reserved names `information_schema` and `system` cannot be used.     |                                                       |
| `git.repositories-file`         | Path to a JSON file defining named `credentials` profiles and per-repository settings (`url`, `credentials`, `mode`, `fetchInterval`, `fetchRefspecs`, `cloneDepth`, `filter`, `writable`, `protectedBranches`), with `${ENV:VAR}` expansion. | |
| `git.allowed-schemes`           | Comma-separated list of allowed URL schemes. Add `file` to allow local repositories.                                                                                            | `https,ssh`                                           |
| `git.username`                  | Default username used to authenticate to HTTP/HTTPS repositories. Required when `git.password` is set.                                                                          |                                                       |
| `git.password`                  | Default password or access token used to authenticate to HTTP/HTTPS repositories. Rejected with non-loopback plaintext `http` URLs.                                             |                                                       |
| `git.ssh.private-key-path`      | Path to an SSH private key file for `ssh://` repositories. Cannot be combined with `git.ssh.private-key`.                                                                       |                                                       |
| `git.ssh.private-key`           | Inline PEM/OpenSSH private key content (for example `${ENV:GIT_SSH_KEY}`) for `ssh://` repositories.                                                                            |                                                       |
| `git.ssh.passphrase`            | Passphrase for an encrypted SSH private key.                                                                                                                                    |                                                       |
| `git.ssh.known-hosts-path`      | Path to an OpenSSH `known_hosts` file used to verify SSH server host keys.                                                                                                      |                                                       |
| `git.ssh.strict-host-key-checking` | Reject SSH connections whose server host key is not matched in `git.ssh.known-hosts-path`. Mismatched or `@revoked` keys are always rejected.                               | `true`                                                |
| `git.http.ssl-verify`           | Verify TLS certificates for `https://` repositories.                                                                                                                            | `true`                                                |
| `git.http.ssl-truststore-path`  | Path to a JKS or PKCS12 truststore containing custom CA certificates for `https://` repositories.                                                                               |                                                       |
| `git.http.ssl-truststore-password` | Password for `git.http.ssl-truststore-path`.                                                                                                                                 |                                                       |
| `git.http.proxy-host`           | Hostname of an HTTP proxy for `http://` and `https://` repositories. Requires `git.http.proxy-port`.                                                                            |                                                       |
| `git.http.proxy-port`           | Port of the HTTP proxy (`1`-`65535`).                                                                                                                                           |                                                       |
| `git.http.proxy-username`       | Username for HTTP proxy Basic authentication.                                                                                                                                   |                                                       |
| `git.http.proxy-password`       | Password for HTTP proxy Basic authentication. Requires `git.http.proxy-username`.                                                                                               |                                                       |
| `git.clone-mode`                | Repository storage mode: `remote_clone` (bare clone in `git.cache-directory`), `local_direct` (read local `file://` repo in place without cloning), or `partial_clone` (requires `git.clone-depth` or `git.filter`). | `remote_clone` |
| `git.clone-depth`               | Maximum commit depth for shallow fetches (minimum `1`).                                                                                                                         |                                                       |
| `git.filter`                    | Git partial clone filter spec, such as `blob:none` or `blob:limit=1m`.                                                                                                          |                                                       |
| `git.fetch-refspecs`            | Comma-separated Git refspecs fetched into cached bare clones.                                                                                                                   | `+refs/heads/*:refs/heads/*,+refs/tags/*:refs/tags/*` |
| `git.allow-writes`              | Master catalog switch enabling write operations on repositories that also set `writable=true`.                                                                                  | `false`                                               |
| `git.writable`                  | Default per-repository writable flag (writes require both `git.allow-writes=true` and `writable=true`). Exposed in `git.system.repositories`.                                   | `false`                                               |
| `git.protected-branches`        | Comma-separated branch glob patterns protected from writes and destructive updates (overridable per repository in `git.repositories-file`). `*` matches a single path segment (`release/*` matches `release/1.0`, not `release/2026/1.0`; use `release/**` for nested segments). | `main,master,release/*`                               |
| `git.allow-protected-branch-writes` | Allow non-destructive fast-forward writes to branches matching `git.protected-branches`. Deleting or force-updating protected branches remains blocked.                     | `false`                                               |
| `git.allow-force-push`          | Allow non-fast-forward ref updates and force-with-lease pushes when session property `allow_force_update=true`. Always enforces compare-and-swap expected remote OID leases (never blind force).          | `false`                                               |
| `git.author-email-template`     | Template for default commit author and committer email addresses, supporting `${user}`.                                                                                         | `${user}@trino.local`                                 |
| `git.allow-auto-commit-message` | Generate a default commit message when `commit_message` is omitted.                                                                                                             | `false`                                               |
| `git.include-query-id-trailer`  | Append a `Trino-Query-Id: <query_id>` trailer to commits created by the connector.                                                                                              | `true`                                                |
| `git.max-write-payload-bytes`   | Maximum total file-content payload size in bytes accepted by a single write operation (`1kB`-`1GB`); metadata inputs are bounded separately (max 10,000 changes, 4,096-byte paths, 1 MiB commit messages, 64 additional parents). | `64MB`                                                |
| `git.cache-directory`           | Directory where every node clones `remote_clone` / `partial_clone` repositories. Must be a real directory owned by and accessible only by the user running Trino.               | `${java.io.tmpdir}/trino-git`                         |
| `git.fetch-interval`            | Minimum time between fetching new commits from a repository, on every node. Set to `0s` to always fetch.                                                                        | `1m`                                                  |
| `git.timeout`                   | Timeout for network operations when cloning or fetching a repository.                                                                                                           | `5m`                                                  |
| `git.commits-per-split`         | Maximum number of commits or selected objects read by one split of the `commits`, `commit_stats`, `trees`, `diff_stats`, and filtered `objects` tables.                         | `1000`                                                |
| `git.split-affinity`            | Hint the scheduler to prefer the same worker for splits of a repository to reuse its local clone. Set to `false` to spread splits across workers.                               | `true`                                                |
| `git.pack-cache-size`           | Total JVM-wide size of the JGit pack window cache (`WindowCacheConfig.packedGitLimit`).                                                                                         | `64MB`                                                |
| `git.delta-base-cache-size`     | Maximum size of each JGit `WindowCursor` delta base cache (`WindowCacheConfig.deltaBaseCacheLimit`).                                                                            | `10MB`                                                |
| `git.pack-window-size`          | Window size for JGit packfile reads, must be a power of 2 (`WindowCacheConfig.packedGitWindowSize`).                                                                            | `64kB`                                                |
| `git.max-blob-size`             | Maximum blob size decoded into `objects.text`, `files.contents`, `files.text`, and `notes.contents`.                                                                            | `10MB`                                                |
| `git.max-patch-bytes`           | Maximum unified diff patch size in bytes for `diffs.patch` before truncation (`diffs.is_truncated`).                                                                            | `1MB`                                                 |

Keep credentials out of the catalog file by reading them from environment variables, for example
`git.password=${ENV:GIT_TOKEN}`. For GitHub, use a token as the password and any non-empty username.

## `git.repositories-file` JSON format

Use `git.repositories-file` to configure multiple repositories with isolated credential profiles and per-repository storage settings.
`${ENV:VAR}` expansion is supported in `url`, `username`, `password`, `sshPrivateKeyPath`, `sshPrivateKey`, `sshPassphrase`, `sshKnownHostsPath`, `httpSslTruststorePath`, `httpSslTruststorePassword`, `httpProxyHost`, `httpProxyUsername`, and `httpProxyPassword`.
Unknown or duplicate JSON keys are rejected. Set `"credentials": "none"` on a repository to force anonymous access instead of inheriting catalog-level credentials.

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

After restarting Trino, the `git` catalog has the tables described below in the `default` schema.

To see who added and deleted the most lines:

```sql
SELECT
    c.author_name,
    count(DISTINCT c.object_id) AS commits,
    sum(s.added_lines) AS added_lines,
    sum(s.deleted_lines) AS deleted_lines
FROM commits c
JOIN diff_stats s ON s.commit_id = c.object_id
GROUP BY c.author_name
ORDER BY commits DESC
LIMIT 5;
```

See [examples/achievements.sql](examples/achievements.sql) for more complex queries.

# Tables

The `commits`, `diff_stats` and `trees` tables read every commit reachable from any ref:
`HEAD`, branches and tags of the remote repository.

## `branches`

Branches of the remote repository.

| Column          | Type      | Description                                                                   |
|-----------------|-----------|-------------------------------------------------------------------------------|
| `object_id`     | `varchar` | Id of the commit the branch points to                                         |
| `name`          | `varchar` | Full ref name, like `refs/heads/main`                                         |
| `is_merged`     | `boolean` | Whether the branch is merged into the `HEAD` commit                           |
| `short_name`    | `varchar` | Branch name without the `refs/heads/` prefix                                  |
| `is_head`       | `boolean` | Whether symbolic `HEAD` points to this branch                                 |
| `ahead_of_head` | `integer` | Number of commits reachable from this branch but not from `HEAD`              |
| `behind_head`   | `integer` | Number of commits reachable from `HEAD` but not from this branch              |

## `commits`

| Column                        | Type                                          | Description                                                                                                                         |
|-------------------------------|-----------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------|
| `object_id`                   | `varchar`                                     | Commit id                                                                                                                           |
| `author_name`                 | `varchar`                                     | Author name                                                                                                                         |
| `author_email`                | `varchar`                                     | Author email                                                                                                                        |
| `committer_name`              | `varchar`                                     | Committer name                                                                                                                      |
| `committer_email`             | `varchar`                                     | Committer email                                                                                                                     |
| `message`                     | `varchar`                                     | Full commit message                                                                                                                 |
| `parents`                     | `array(varchar)`                              | Ids of the parent commits                                                                                                           |
| `tree_id`                     | `varchar`                                     | Id of the root tree                                                                                                                 |
| `commit_time`                 | `timestamp(0) with time zone`                 | Time when the commit was made, in the committer's time zone                                                                         |
| `author_time`                 | `timestamp(0) with time zone`                 | Time when the change was originally made, in the author's time zone, which differs from commit_time after a rebase or a cherry-pick |
| `subject`                     | `varchar`                                     | Commit subject (first paragraph of the commit message joined with spaces)                                                           |
| `parent_count`                | `integer`                                     | Number of parent commits                                                                                                            |
| `is_merge`                    | `boolean`                                     | Whether the commit has more than one parent                                                                                         |
| `encoding`                    | `varchar`                                     | Declared or default (`UTF-8`) character encoding of the commit message                                                              |
| `trailers`                    | `array(row(key varchar, value varchar))`      | Structured key-value trailers parsed from the commit footer                                                                         |
| `is_signed`                   | `boolean`                                     | Whether the commit contains a cryptographic signature                                                                               |
| `signature_type`              | `varchar`                                     | Signature format (`gpg`, `ssh`, `x509`, `unknown`), or `NULL` if unsigned                                                           |
| `signature`                   | `varchar`                                     | Raw cryptographic signature payload, `NULL` if unsigned                                                                             |
| `author_tz_offset_minutes`    | `integer`                                     | Raw author timezone offset in minutes                                                                                               |
| `committer_tz_offset_minutes` | `integer`                                     | Raw committer timezone offset in minutes                                                                                            |

Time zone offsets that are out of range, which some old repositories have, like `+5000`, are read as UTC.

## `diff_stats`

Files changed in every commit compared with its first parent, with renames detected.
Merge commits are compared only with their first parent, like `git log -p --first-parent`,
and root commits with an empty tree, so all their files are added.
Copies are reported only for files moved to more than one path in the same commit: one is a rename, and the others
are copies. Copying a file that is kept is an added file.

| Column             | Type      | Description                                                         |
|--------------------|-----------|---------------------------------------------------------------------|
| `commit_id`        | `varchar` | Commit id                                                           |
| `old_commit_id`    | `varchar` | Id of the first parent commit, `NULL` for a root commit             |
| `object_id`        | `varchar` | Id of the new file contents, `NULL` for a deleted file              |
| `old_object_id`    | `varchar` | Id of the old file contents, `NULL` for an added file               |
| `path_name`        | `varchar` | New file path, `NULL` for a deleted file                            |
| `old_path_name`    | `varchar` | Old file path, `NULL` for an added file                             |
| `change_type`      | `varchar` | One of `added`, `modified`, `deleted`, `renamed`, `copied`          |
| `similarity_score` | `integer` | Similarity of the old and new file for renames and copies, 0 to 100 |
| `added_lines`      | `integer` | Number of added lines, `NULL` for binary files                      |
| `deleted_lines`    | `integer` | Number of deleted lines, `NULL` for binary files                    |

## `objects`

Contents and metadata of every file (blob) reachable from any branch or tag.
Loose and whole packed blobs stream `size`, `is_binary`, and `line_count` without inflating full payloads; JGit materializes packed delta blobs when reading stream contents or validating selected object IDs.

| Column       | Type        | Description                                                                                     |
|--------------|-------------|-------------------------------------------------------------------------------------------------|
| `object_id`  | `varchar`   | Blob id                                                                                         |
| `contents`   | `varbinary` | File contents, `NULL` for blobs too large to load, over 50 MB by default                        |
| `size`       | `bigint`    | Uncompressed blob size in bytes                                                                 |
| `is_binary`  | `boolean`   | Whether the blob appears binary based on an 8 KB header probe                                   |
| `line_count` | `integer`   | Number of lines in a text blob, `NULL` for binary blobs                                         |
| `text`       | `varchar`   | UTF-8 decoded text contents, `NULL` for binary blobs or blobs exceeding `git.max-blob-size`     |

## `tags`

| Column         | Type                          | Description                                                                |
|----------------|-------------------------------|----------------------------------------------------------------------------|
| `object_id`    | `varchar`                     | Id of the object the tag points to: a tag object, commit, tree, or blob    |
| `commit_id`    | `varchar`                     | Id of the tagged commit, `NULL` if the tag points to a tree or a blob      |
| `name`         | `varchar`                     | Full ref name, like `refs/tags/v1.0`                                       |
| `tag_time`     | `timestamp(0) with time zone` | Time of an annotated tag, `NULL` for lightweight tags and tags without one |
| `is_annotated` | `boolean`                     | Whether the tag is an annotated tag object                                 |
| `target_type`  | `varchar`                     | Git object type of the tagged target: `commit`, `tree`, `blob`, or `tag`   |
| `tagger_name`  | `varchar`                     | Tagger name for annotated tags, `NULL` otherwise                           |
| `tagger_email` | `varchar`                     | Tagger email for annotated tags, `NULL` otherwise                          |
| `message`      | `varchar`                     | Message of an annotated tag, `NULL` for lightweight tags                   |
| `is_signed`    | `boolean`                     | Whether an annotated tag contains a cryptographic signature                |
| `signature`    | `varchar`                     | Raw cryptographic signature payload of an annotated tag, `NULL` if unsigned|

## `trees`

All files and directories in every commit. Directories come before their contents.

| Column       | Type                    | Description                                                                                              |
|--------------|-------------------------|----------------------------------------------------------------------------------------------------------|
| `commit_id`  | `varchar`               | Commit id                                                                                                |
| `file_mode`  | `varchar`               | One of `file`, `executable`, `symlink`, `submodule`, `directory`                                         |
| `mode`       | `varchar`               | Raw file mode in octal, like `100644`, the same as in `git ls-tree`                                      |
| `object_id`  | `varchar`               | Id of the file contents, the directory tree, or the submodule commit                                     |
| `file_name`  | `varchar`               | File name                                                                                                |
| `path_name`  | `varchar`               | Full file path                                                                                           |
| `attributes` | `map(varchar, varchar)` | Git attributes of the file from `.gitattributes`, `true` or `false` for attributes that are set or unset |
| `depth`      | `integer`               | Number of parent directories of the file                                                                 |

## `idents`

Authors and committers grouped into people: names used with the same email, and emails used with the same name,
belong to the same person, also indirectly. Names and emails are first mapped using the `.mailmap` file from `HEAD`,
like `git shortlog` does, and the mapped identity becomes the main one.
Otherwise, the main identity is the first name and email in alphabetical order.

| Column         | Type             | Description                          |
|----------------|------------------|--------------------------------------|
| `email`        | `varchar`        | Main email                           |
| `name`         | `varchar`        | Main name                            |
| `extra_emails` | `array(varchar)` | Other emails used by the same person |
| `extra_names`  | `array(varchar)` | Other names used by the same person  |

## `commit_stats`

The original ten columns of `commits` (`object_id` through `author_time`), plus per-commit diff totals computed directly in a single pass without joining `diff_stats`:
`added_lines` (`bigint`), `deleted_lines` (`bigint`), `changed_files` (`bigint`),
average `similarity_score` (`double`, `NULL` if there are no renames or copies), and `change_types` (`array(varchar)`).

## `files`

Current file tree snapshot at a single commit (default `HEAD`), avoiding full-history scans of `trees`.
Supports SQL time-travel via `FOR VERSION AS OF '<ref-or-sha>'` (following `gitrevisions` precedence: exact ref name, then `refs/tags/<name>`, then `refs/heads/<name>`, then `refs/remotes/<name>`, then reachable full or abbreviated commit SHAs) and `FOR TIMESTAMP AS OF <timestamp-or-date>` (following `HEAD`'s first-parent mainline history; `DATE` and `TIMESTAMP` without time zone are interpreted in the Trino session time zone):

```sql
SELECT path, size, text FROM files FOR VERSION AS OF 'v1.0' WHERE path LIKE 'src/%';
SELECT path, object_id FROM files FOR TIMESTAMP AS OF TIMESTAMP '2024-06-01 00:00:00 UTC';
```

| Column       | Type                    | Description                                                                                     |
|--------------|-------------------------|-------------------------------------------------------------------------------------------------|
| `path`       | `varchar`               | Full file path                                                                                  |
| `file_name`  | `varchar`               | File name                                                                                       |
| `directory`  | `varchar`               | Parent directory path, empty string for root files                                              |
| `file_mode`  | `varchar`               | One of `file`, `executable`, `symlink`, `submodule`                                             |
| `mode`       | `varchar`               | Raw file mode in octal, like `100644`                                                           |
| `object_id`  | `varchar`               | Id of the blob or submodule commit                                                              |
| `size`       | `bigint`                | Uncompressed blob size in bytes, `NULL` for submodules                                          |
| `is_binary`  | `boolean`               | Whether the blob appears binary, `NULL` for submodules                                          |
| `contents`   | `varbinary`             | Raw file bytes, `NULL` for submodules or blobs exceeding `git.max-blob-size`                    |
| `text`       | `varchar`               | UTF-8 decoded text, `NULL` for submodules, binary blobs, or blobs exceeding `git.max-blob-size` |
| `attributes` | `map(varchar, varchar)` | Git attributes from `.gitattributes`                                                            |
| `depth`      | `integer`               | Number of parent directories of the file                                                        |

## `refs`

All fetched references (`HEAD`, branches, tags, remotes, notes, pull/merge requests, replace refs, and symbolic refs).

| Column             | Type      | Description                                                                        |
|--------------------|-----------|------------------------------------------------------------------------------------|
| `name`             | `varchar` | Full ref name, like `HEAD` or `refs/heads/main`                                    |
| `ref_type`         | `varchar` | Namespace: `head`, `branch`, `tag`, `remote`, `note`, `pull`, `replace`, `other`   |
| `object_id`        | `varchar` | Direct object id, `NULL` for unborn refs                                           |
| `peeled_object_id` | `varchar` | Peeled target object id after dereferencing tag objects, `NULL` for unborn refs    |
| `target_type`      | `varchar` | Git object type of the peeled target (`commit`, `tree`, `blob`, `tag`)             |
| `is_symbolic`      | `boolean` | Whether the ref is symbolic                                                        |
| `symbolic_target`  | `varchar` | Symbolic target ref name, `NULL` if not symbolic                                   |

## `diffs`

Unified diff patches and structured hunks per changed file in each commit (split in parallel by commit).

| Column             | Type                                                                                         | Description                                                         |
|--------------------|----------------------------------------------------------------------------------------------|---------------------------------------------------------------------|
| `commit_id`        | `varchar`                                                                                    | Commit id                                                           |
| `old_commit_id`    | `varchar`                                                                                    | First parent commit id, `NULL` for a root commit                    |
| `object_id`        | `varchar`                                                                                    | New blob id, `NULL` for a deleted file                              |
| `old_object_id`    | `varchar`                                                                                    | Old blob id, `NULL` for an added file                               |
| `path_name`        | `varchar`                                                                                    | New file path, `NULL` for a deleted file                            |
| `old_path_name`    | `varchar`                                                                                    | Old file path, `NULL` for an added file                             |
| `change_type`      | `varchar`                                                                                    | One of `added`, `modified`, `deleted`, `renamed`, `copied`          |
| `similarity_score` | `integer`                                                                                    | Similarity score for renames and copies, 0 to 100                   |
| `patch`            | `varchar`                                                                                    | Unified diff text bounded by `git.max-patch-bytes`                  |
| `is_truncated`     | `boolean`                                                                                    | Whether `patch` was truncated at `git.max-patch-bytes`              |
| `hunks`            | `array(row(old_start integer, old_lines integer, new_start integer, new_lines integer))`     | Structured hunk line ranges parsed from the diff                    |

## `submodules`

Submodule definitions parsed from `.gitmodules` (up to 1 MiB; malformed or oversized `.gitmodules` files are skipped while preserving tree gitlink entries) joined with `FileMode.GITLINK` tree entries per commit.

| Column                | Type      | Description                                                        |
|-----------------------|-----------|--------------------------------------------------------------------|
| `commit_id`           | `varchar` | Commit id                                                          |
| `name`                | `varchar` | Submodule name from `.gitmodules`, `NULL` for orphan gitlinks      |
| `path`                | `varchar` | Submodule path in the repository tree                              |
| `url`                 | `varchar` | Sanitized submodule URL from `.gitmodules`, `NULL` if absent       |
| `branch`              | `varchar` | Tracked branch from `.gitmodules`, `NULL` if absent                |
| `submodule_commit_id` | `varchar` | Submodule commit id from the gitlink entry, `NULL` if absent       |

## `notes`

Git notes stored under `refs/notes/*` (configure `git.fetch-refspecs` to include `+refs/notes/*:refs/notes/*` for remote clones).

| Column             | Type      | Description                                                      |
|--------------------|-----------|------------------------------------------------------------------|
| `note_ref`         | `varchar` | Full notes ref name, like `refs/notes/commits`                   |
| `target_object_id` | `varchar` | Annotated target object id                                       |
| `note_object_id`   | `varchar` | Note blob object id                                              |
| `contents`         | `varchar` | UTF-8 note text, `NULL` if exceeding `git.max-blob-size`         |

## `config`

Repository Git configuration entries with credentials, tokens, `http.*.extraHeader`, `http.cookieFile`, `http.proxy`, `remote.*.proxy`, `credential.*`, and URL userinfo/query parameters redacted.

| Column       | Type      | Description                                                |
|--------------|-----------|------------------------------------------------------------|
| `section`    | `varchar` | Config section name                                        |
| `subsection` | `varchar` | Config subsection name (sanitized), `NULL` for top-level   |
| `name`       | `varchar` | Config key name                                            |
| `value`      | `varchar` | Redacted config value                                      |

## `reflog`

Local reflog entries (available in repositories with reflogs enabled, such as `local_direct` worktrees).

| Column          | Type                          | Description                                                 |
|-----------------|-------------------------------|-------------------------------------------------------------|
| `ref_name`      | `varchar`                     | Full ref name, like `HEAD` or `refs/heads/main`             |
| `entry_index`   | `integer`                     | Zero-based reverse chronological index (0 is most recent)   |
| `old_object_id` | `varchar`                     | Previous object id                                          |
| `new_object_id` | `varchar`                     | New object id                                               |
| `who_name`      | `varchar`                     | Name of the person who recorded the entry                   |
| `who_email`     | `varchar`                     | Email of the person who recorded the entry                  |
| `entry_time`    | `timestamp(0) with time zone` | Timestamp of the reflog entry                               |
| `comment`       | `varchar`                     | Reflog message                                              |

# Filtering

These filters make the connector read less data:
* `commits.object_id`, `commit_stats.object_id`, `trees.commit_id`, `diff_stats.commit_id`, `diffs.commit_id`, and `submodules.commit_id` - only the selected commits are read.
* `commits.commit_time` and `commit_stats.commit_time` - commits outside the time range are skipped during scanning.
* `objects.object_id` - only the selected objects are read (in parallel chunks), and they don't have to be reachable from any branch or tag.
* `trees.path_name`, `files.path`, `diff_stats.path_name`, `diffs.path_name`, and `submodules.path` - exact paths and directory prefixes (`LIKE 'dir/%'`) skip unrelated paths. `diff_stats.old_path_name` and `diffs.old_path_name` support exact path filters. Trino still applies these filters, because the connector also returns directories containing matching files, and renames of them.
* `trees.depth` and `files.depth` - upper bounds on `depth` (including dynamic filters) prune deeper subdirectories.
* `branches.name`, `tags.name`, `refs.name`, `notes.note_ref`, `reflog.ref_name`, `diff_stats.change_type`, and `diffs.change_type` - pushed down directly.
* `LIMIT` - stops scanning early (including lazy reflog loading) when no residual filter remains.

Filters need to compare columns with constants, like `path_name = 'README.md'` or `object_id IN (...)`, or join predicates via dynamic filtering.

## `system.repositories`

Coordinator system table reporting live status and metadata for every configured repository schema (`SELECT * FROM git.system.repositories`):

| Column               | Type                          | Description                                                                        |
|----------------------|-------------------------------|------------------------------------------------------------------------------------|
| `schema_name`        | `varchar`                     | Configured schema name                                                             |
| `url`                | `varchar`                     | Sanitized repository URL                                                           |
| `mode`               | `varchar`                     | Storage mode: `remote_clone`, `local_direct`, or `partial_clone`                   |
| `writable`           | `boolean`                     | Whether the repository is marked writable (writes also require catalog `git.allow-writes = true`) |
| `head_ref`           | `varchar`                     | Symbolic `HEAD` target ref name, `NULL` if detached, unborn, or not loaded         |
| `head_commit_id`     | `varchar`                     | Commit id pointed to by `HEAD`, `NULL` if unborn or not loaded                     |
| `branch_count`       | `bigint`                      | Number of branches (`refs/heads/*`), `NULL` if not loaded                          |
| `tag_count`          | `bigint`                      | Number of tags (`refs/tags/*`), `NULL` if not loaded                               |
| `ref_count`          | `bigint`                      | Total number of refs, `NULL` if not loaded                                         |
| `last_fetch_time`    | `timestamp(3) with time zone` | Time of the last successful fetch, `NULL` if never fetched                         |
| `refresh_generation` | `bigint`                      | Current refresh generation for this repository                                     |
| `cache_size_bytes`   | `bigint`                      | Disk size of the cached clone in bytes, `NULL` for `local_direct` or uncloned repos|
| `status`             | `varchar`                     | Repository status: `ready`, `not_loaded`, or `error`                               |
| `last_error`         | `varchar`                     | Last sanitized clone, fetch, or open error message, `NULL` if none                 |

# Table Functions

All table functions live in `git.system`, resolve refs against the transaction's pinned snapshot, enforce `SELECT` authorization on the underlying repository tables (`commits`, `diffs`, `files`) while rejecting unsupported row filters and column masks, and support column projection and `LIMIT` pushdown. Supported downstream `WHERE` pushdown columns are: `diff` (`path_name`, `old_path_name`, `change_type`), `tree` (`path`, `depth`), and `grep` (`path`); `log` and `blame` push down `LIMIT` only.

* **`git.system.log(schema, from_ref, to_ref, first_parent, path, max_count)`**:
  walks commit history (`from_ref..to_ref`, defaulting to `to_ref = 'HEAD'`, `first_parent = false`), returning all `commits` columns with original parent metadata plus 1-based `commit_order`.
  ```sql
  SELECT commit_order, object_id, subject
  FROM TABLE(git.system.log(schema => 'default', from_ref => 'v1.0', to_ref => 'main', first_parent => true, max_count => 20));
  ```
* **`git.system.diff(schema, from_ref, to_ref, three_dot, detect_renames, include_patch)`**:
  diffs two refs (or `merge_base(from_ref, to_ref)..to_ref` when `three_dot => true`), returning the `diffs` schema with `old_commit_id` set to the compared base commit or merge base. When `include_patch => false`, `patch` is `''`, `is_truncated` is `false`, and `hunks` is `[]`.
  ```sql
  SELECT path_name, change_type, patch
  FROM TABLE(git.system.diff(schema => 'default', from_ref => 'main', to_ref => 'feature', three_dot => true));
  ```
* **`git.system.blame(schema, path, ref, follow_renames, ignore_whitespace)`**:
  returns line-by-line authorship (`line_number`, `commit_id`, `original_path`, `original_line_number`, `author_name`, `author_email`, `author_time`, `line_content`) for a text file, enforcing `git.max-blob-size` across both the target revision and historical revisions inspected by blame (with a cumulative historical blob budget).
  ```sql
  SELECT line_number, author_name, original_path, line_content
  FROM TABLE(git.system.blame(schema => 'default', path => 'README.md', ref => 'HEAD'));
  ```
* **`git.system.tree(schema, ref, path_prefix, recursive)`**:
  lists tree entries at `ref` (`path`, `file_name`, `file_mode`, `mode`, `object_id`, `size`, `is_binary`, `attributes`, `depth`).
  Quote `"RECURSIVE"` (uppercase) when passing it by name because `RECURSIVE` is a Trino SQL keyword, or pass arguments positionally.
  ```sql
  SELECT path, file_mode, size
  FROM TABLE(git.system.tree(schema => 'default', ref => 'v1.0', path_prefix => 'src', "RECURSIVE" => false));
  ```
* **`git.system.grep(schema, pattern, ref, path_glob, ignore_case, max_matches_per_file)`**:
  runs a lazily split, parallelized regular expression search (Java `Pattern` syntax, max length 4,096, guarded by a 1,000,000 character-probe limit per line against character-consuming backtracking) across text files up to `git.max-blob-size`, skipping binary files (`path`, `object_id`, `line_number`, `line_content`, `matched_text`). Emits the first match per line up to `max_matches_per_file` (default `100`, allowed range `1..100000`). `path_glob` uses a linear-time non-backtracking Unicode code-point matcher supporting `*`, `**`, `?`, and `[...]`.
  ```sql
  SELECT path, line_number, matched_text, line_content
  FROM TABLE(git.system.grep(schema => 'default', pattern => 'TODO|FIXME', path_glob => 'src/**/*.java', ignore_case => true));
  ```

# Scalar Functions

## Stateless Functions

Registered globally by the plugin:

* `git_subject(message)` - extracts the first paragraph of a commit message joined with spaces.
* `git_parse_trailers(message)` - parses structured `array(row(key varchar, value varchar))` trailers from a commit message footer.
* `git_short_id(object_id[, length])` - abbreviates a 40-character hex object ID to lowercase hex (`length` 4..40, default 7).
* `git_valid_object_id(value)` - returns `true` when `value` is a 40-character hexadecimal Git object ID.

## Catalog-Scoped Functions (`git.system`)

Cache repository refs, bounded reachability and ancestry indexes, and scalar results in node-level weight-bounded caches (cleaned up per query on the coordinator and expired by TTL on workers). Literal calls are evaluated on the coordinator using the transaction's pinned snapshot (preserved across explicit multi-statement transactions). Per-row calls executed on workers alongside a co-located `git` table scan inherit the coordinator-pinned snapshot from the split; worker executions that cannot establish a pinned snapshot (for example, after a remote exchange to a worker without a split for that schema, or over rows from another connector) fail with `NOT_SUPPORTED` instead of reading unpinned refs. Authorization is controlled at the catalog function level (`EXECUTE` on `git.system.*`), so multi-repository catalogs with per-repository access boundaries should restrict `EXECUTE` or isolate sensitive repositories into separate catalogs.

* `git.system.is_ancestor(schema, ancestor_ref, descendant_ref)` - returns `true` if `ancestor_ref` is an ancestor of (or equal to) `descendant_ref`.
* `git.system.merge_base(schema, ref1, ref2)` - returns the best common ancestor commit ID, or `NULL` for unrelated histories.
* `git.system.resolve_ref(schema, revstr)` - resolves refs, reachable full/abbreviated SHAs, `~N`/`^N`, `^{type}` (including `^{object}`), and `rev:path`, returning `NULL` if unresolved. On filtered partial clones, abbreviated SHAs, non-commit/non-tag full SHAs, and paths requiring omitted trees fail with `NOT_SUPPORTED`.
* `git.system."describe"(schema, ref)` (alias `git.system.git_describe(schema, ref)`) - describes `ref` from the nearest reachable annotated tag by commit count (`<tag>` or `<tag>-<n>-g<sha>`), or `NULL` if no annotated tag is reachable. Note: quote `"describe"` or use `git_describe` because `DESCRIBE` is a Trino SQL keyword.

# Session Properties

Write behavior can be configured per Trino session via `SET SESSION git.<property> = <value>`:

| Property                   | Type      | Description                                                                                                                                      | Default                                             |
|----------------------------|-----------|--------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------|
| `branch`                   | `varchar` | Target branch for write operations (short name or `refs/heads/...`).                                                                             | Repository symbolic `HEAD` branch                   |
| `commit_message`           | `varchar` | Commit message for write operations (required unless `git.allow-auto-commit-message=true`).                                                      | `NULL`                                              |
| `author_name`              | `varchar` | Commit author name.                                                                                                                              | Trino session user                                  |
| `author_email`             | `varchar` | Commit author email.                                                                                                                             | Rendered `git.author-email-template`                |
| `push`                     | `boolean` | Push commits and ref updates atomically to the remote with compare-and-swap expected-OID leases. Set `false` to stage local commits on the coordinator before pushing. | `true` for remote repos, `false` for `local_direct` |
| `allow_empty_commit`       | `boolean` | Allow creating a commit with no tree changes.                                                                                                    | `false`                                             |
| `create_branch_if_missing` | `boolean` | Create the target branch if it does not exist yet.                                                                                               | `false`                                             |
| `allow_force_update`       | `boolean` | Allow non-fast-forward ref updates and force-with-lease pushes when `git.allow-force-push=true`.                                                 | `false`                                             |

# SQL DML (Write Operations)

When both `git.allow-writes=true` and repository `writable=true` are enabled, the connector supports standard Trino SQL DML on the following tables:

* **`branches`** (`INSERT`, `UPDATE`, `DELETE`, `MERGE`):
  * `INSERT INTO git.default.branches (name, object_id)` creates new branches (short names or `refs/heads/...`) and fails if a branch already exists.
  * `UPDATE git.default.branches SET object_id = ... WHERE ...` advances branches fast-forward only unless both `git.allow-force-push=true` and `SET SESSION git.allow_force_update = true` are set.
  * `DELETE FROM git.default.branches WHERE ...` deletes matching branches atomically while enforcing `git.protected-branches`.
* **`tags`** (`INSERT`, `UPDATE`, `DELETE`, `MERGE`):
  * `INSERT INTO git.default.tags (name, object_id[, message, tagger_name, tagger_email, tag_time])` creates lightweight tags (`message IS NULL`) or annotated tags (`message IS NOT NULL`).
  * `UPDATE` is rejected unless both `git.allow-force-push=true` and `SET SESSION git.allow_force_update = true` are set.
  * `DELETE FROM git.default.tags WHERE ...` deletes matching tags atomically.
* **`notes`** (`INSERT`, `UPDATE`, `DELETE`, `MERGE`):
  * Mutates `NoteMap` entries (`note_ref` defaults to `refs/notes/commits`) and creates a commit on each modified `refs/notes/*` ref (respecting `git.commit_message` and `git.allow-auto-commit-message`). Only commit-backed (or new) notes refs are supported.
  * For `remote_clone` repositories, include `+refs/notes/*:refs/notes/*` in `git.fetch-refspecs`.
* **`files`** (`INSERT`, `UPDATE`, `DELETE`, `MERGE`):
  * Each non-empty DML statement produces **one atomic Git commit** on `git.branch` (or symbolic `HEAD`) with `git.commit_message` and compare-and-swap ref updates:
    ```sql
    SET SESSION git.branch = 'refs/heads/bot/bump-versions';
    SET SESSION git.commit_message = 'Bump dependency versions';

    UPDATE git.default.files
    SET text = replace(text, '<version>1.0</version>', '<version>2.0</version>')
    WHERE path LIKE '%/pom.xml';
    ```
  * Supports `path`, `mode` (`100644`/`100755`/`120000`), `file_mode` (`file`/`executable`/`symlink`), binary `contents`, and UTF-8 `text`. Renames, path swaps, and mode-only updates preserve existing blob objects.
  * Zero-row statements are no-ops and do not create a commit. Statements that leave the tree unchanged require `SET SESSION git.allow_empty_commit = true`. Creating a missing branch (`create_branch_if_missing = true`) starts from an empty tree (orphan commit). Historical `FOR VERSION AS OF` / `FOR TIMESTAMP AS OF` snapshots, non-UTF-8 raw filenames, submodules (`160000`), and `UPDATE`/`DELETE`/`MERGE` on a `remote_clone` branch with unpushed pending writes are rejected.
* **`objects` and `commits`** (`INSERT` only, plumbing workflows):
  * `INSERT INTO git.default.objects (contents)` (or `(text)`) writes blobs directly to the object database.
  * `INSERT INTO git.default.commits (tree_id, parents, message, ...)` creates orphan (`ARRAY[]`), single-parent, or merge commits directly.
  * Standard SQL `INSERT` returns only row counts (not generated object IDs). Blob IDs are deterministic SHA-1 hashes matching `git hash-object`; commit IDs are deterministic when `author_*`/`committer_*` fields and timestamps are specified explicitly and `git.include-query-id-trailer=false`.
  * Because Git cannot push unreferenced objects without a ref, `remote_clone` repositories require `SET SESSION git.push = false` (staging objects locally until a subsequent branch or tag write references and pushes them); `local_direct` repositories write directly into the local object database.

# Procedures

* `CALL git.system.refresh([schema_name])` - makes every node fetch new commits the next time it reads a repository,
  without waiting for `git.fetch-interval`. Pass a schema name, like `CALL git.system.refresh('default')`,
  to refresh only that repository.

When `git.allow-writes=true` and repository `writable=true` are enabled, the connector also exposes high-level in-core Git workflow procedures on the coordinator under the repository lock:

* `CALL git.system.commit_file(schema, branch, path, content, message[, mode => '100644', push => ...])` - upserts a file on `branch` in a single atomic commit.
* `CALL git.system.delete_file(schema, branch, path, message[, push => ...])` - deletes an existing file on `branch` in a single atomic commit.
* `CALL git.system.create_branch(schema, branch[, from_ref => 'HEAD', push => ...])` - creates a new branch pointing to `from_ref`.
* `CALL git.system.delete_branch(schema, branch[, force => false, push => ...])` - deletes a branch (requires `force => true` if unmerged into `HEAD`; always enforces protected branches).
* `CALL git.system.create_tag(schema, tag[, target_ref => 'HEAD', message => NULL, push => ...])` - creates a lightweight (`message IS NULL`) or annotated tag.
* `CALL git.system.merge(schema, source_ref, target_branch[, strategy => 'recursive', fast_forward => 'allow', message => NULL, push => ...])` - performs an in-core fast-forward or 3-way merge (`recursive`, `resolve`, `ours`, `theirs`; `fast_forward` in `allow`, `only`, `no`). Conflicts fail with `GIT_MERGE_CONFLICT` listing the unmerged paths.
* `CALL git.system.cherry_pick(schema, commit_id, target_branch[, push => ...])` - applies a non-merge commit onto `target_branch` via in-core 3-way merge.
* `CALL git.system.revert(schema, commit_id, target_branch[, push => ...])` - reverts a non-merge commit onto `target_branch` via in-core 3-way merge.
* `CALL git.system.push(schema[, ref => NULL, force_with_lease => false])` - atomically pushes staged (`push => false`) refs to the remote with compare-and-swap expected-OID leases (`force_with_lease => true` requires `git.allow-force-push=true` and `SET SESSION git.allow_force_update = true`).
* `CALL git.system.gc(schema[, prune_now => false])` - runs repository garbage collection under the repository lock and builds commit-graph and pack bitmap indexes (rejected while unpushed pending writes, staging refs, or active pinned transaction snapshots exist).

When `push` is omitted (or `NULL`), procedures default to the `git.push` session property (`true` on `remote_clone`, `false` on `local_direct`). Remember that Trino SQL `CALL` statements do not mix positional and named arguments; use all positional or all named (`arg => value`) arguments. Each procedure also enforces the corresponding table privileges on the target schema (`commit_file`: `INSERT` + `UPDATE` on `files`; `delete_file`: `DELETE` on `files`; `create_branch`: `INSERT` on `branches`; `delete_branch`: `DELETE` on `branches`; `create_tag`: `INSERT` on `tags`; `merge`/`cherry_pick`/`revert`: `UPDATE` on `branches`; `push`: `INSERT`/`UPDATE`/`DELETE` on each pending ref's table; `gc`: `OWNERSHIP` on `objects`).

# Dynamic Repository DDL (`CREATE SCHEMA` / `DROP SCHEMA`)

When `git.allow-writes=true` is enabled, operators can register and remove repository schemas at runtime without restarting Trino:

```sql
-- Initialize a new managed bare repository under <git.cache-directory>/catalogs/<catalog>/managed/
CREATE SCHEMA git.sandbox WITH (default_branch = 'main', protected_branches = ARRAY['release/*']);

-- Register an external remote repository referencing a named credential profile from git.repositories-file
CREATE SCHEMA git.service_a WITH (
  url = 'https://github.com/org/service-a.git',
  credential_profile = 'github',
  clone_mode = 'remote_clone',
  writable = true
);

-- Inspect reproducible registration properties
SHOW CREATE SCHEMA git.service_a;

-- Unregister a dynamic schema (static catalog schemas cannot be dropped)
DROP SCHEMA git.sandbox CASCADE;
```

Supported schema properties: `url` (query strings and fragments are rejected for dynamic registrations), `local_path` (requires `file` in `git.allowed-schemes`), `writable`, `clone_mode`, `default_branch` (managed repositories only), `credential_profile` (defaults to `'none'` / anonymous; named profiles from `git.repositories-file` must declare non-empty `allowedUrlPrefixes` matching the target URL; raw secrets are never accepted in SQL DDL), `protected_branches`, `fetch_refspecs`, `fetch_interval`, `clone_depth`, and `filter`. Dynamic schemas persist atomically per catalog to `git.registry-file` (default `<git.cache-directory>/catalogs/<catalog>/.trino-repositories.json`) and propagate non-secret repository metadata to workers inside `GitSplit`.

Managed repositories are stored locally on the coordinator and pin read splits to the coordinator node (`isRemotelyAccessible() == false`). On multi-node clusters where `node-scheduler.include-coordinator=false`, either enable `node-scheduler.include-coordinator=true` or mount a shared filesystem at `git.cache-directory` across all nodes and set `git.shared-managed-storage=true`.

# Governance, Signing, and Tracing

* **Access control:** Set `git.security` to `system` (default), `allow-all`, `read-only`, or `file` (standard Trino `security.config-file`). Set `git.branch-access-control-file` to enforce first-match user/group/schema/branch rules for `write`, `force_push`, and `delete` branch operations (default-deny when configured; omitting `privileges` matches all three privileges, while an explicit empty `privileges` array is rejected):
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
* **SSH commit/tag signing & verification:** Configure `git.signing-format=ssh`, `git.signing-key-path`, optional `git.signing-key-passphrase`, `git.sign-commits=true`, and/or `git.sign-tags=true` to sign commits and annotated tags (lightweight tags have no tag object to sign) with JGit's built-in Apache SSHD signer. Configure `git.allowed-signers-file` (and optional `git.revoked-signers-file`) to verify commit and annotated tag signatures with `SELECT git.system.verify_signature(schema, ref_or_oid)` (returns `'good'`, `'bad'`, `'expired'`, `'unsigned'`, `'unconfigured'`, `'unsupported_format'`, or `'unsupported_object'`; missing or unreadable configured signer/revocation policy files fail closed).
* **OpenTelemetry tracing:** Uses Trino's injected `Tracer` to emit `git.clone`, `git.fetch`, `git.push`, `git.gc`, `git.walk`, and `git.diff` spans with non-secret attributes (`git.schema`, `git.mode`, operation counts) and sanitized error status on failure.

# Limitations

* Every worker clones `remote_clone` and `partial_clone` repositories into `git.cache-directory`, and keeps them there (`local_direct` opens local repositories in place without cloning; symbolic links and linked worktree `.git` pointer files are rejected in `local_direct` mode).
* Filtered `partial_clone` repositories (including `local_direct` repositories configured with a partial clone filter or promisor remote) do not fetch omitted objects on demand. Queries against `objects`, `diff_stats`, `commit_stats`, `diffs`, `submodules`, `notes`, `trees.attributes`, `files` blob/attribute projections (`size`, `is_binary`, `contents`, `text`, `attributes`), non-blob-filtered `trees`/`files`, `.mailmap`-dependent `idents`, `git.system.resolve_ref` with abbreviated SHAs, non-commit/non-tag full SHAs, or omitted trees, and table functions `diff`, `blame`, `grep`, `tree` (blob/attribute columns or non-blob filters), and `log` with `path` on non-blob filters fail with `NOT_SUPPORTED` instead of returning incomplete results.
* Shallow clones (`git.clone-depth` or `local_direct` repositories with shallow commits) reject `diff_stats`, `commit_stats`, `diffs`, `git.system.blame`, `files FOR TIMESTAMP AS OF` timestamps predating the shallow boundary, and indeterminate `is_ancestor`/`merge_base`/`describe` walks with `NOT_SUPPORTED`. On shallow boundary commits, `commits.parent_count` is `0`, `commits.is_merge` is `false`, and `branches.ahead_of_head`/`behind_head` return `NULL` when the walk reaches a shallow boundary.
* Catalog-level credentials apply to repositories that do not select a named profile (or `"none"`) in `git.repositories-file`, and HTTP credentials are always scoped to each repository's scheme, host, and port.
* The connector provides lightweight table and column statistics so Trino can reorder joins such as `commits JOIN trees`.
* Queries can return data up to `git.fetch-interval` old. All tables in one query read the same commits: the coordinator
  pins the refs of every repository when a query first reads it, so the coordinator keeps a clone too.
* Write operations require both `git.allow-writes=true` and repository `writable=true`, are rejected on shallow/partial clones, on refs outside `git.fetch-refspecs`, and on branches checked out in non-bare `local_direct` repositories or linked worktrees, and do not support `RetryMode.RETRIES_ENABLED`. Unpushed changes created with `SET SESSION git.push = false` are staged durably in an isolated coordinator staging repository and remain invisible to distributed read snapshots and object lookups until pushed atomically to the remote (mixed update+delete batches must push deletions separately). Because Git's `receive-pack` protocol does not advertise arbitrary remote symbolic ref aliases, enforce matching server-side branch protection rules alongside `git.protected-branches`.

# Build

Run all the tests (requires `ssh-keygen` on `PATH` for SSH transport tests):

```bash
./mvnw test
```

Build the plugin ZIP package, `target/trino-git-<version>.zip`:

```bash
./mvnw clean package -DskipTests
```

The ZIP has a `trino-git-<version>` directory with the plugin and all its dependencies.
Unzip it, and copy that directory as `plugin/git` on every node in your Trino cluster.

# Deploy

An example command to run the Trino server with a locally built plugin and the `git` catalog:

```bash
VERSION=$(./mvnw help:evaluate -Dexpression=project.version -q -DforceStdout)
TRINO_VERSION=$(./mvnw help:evaluate -Dexpression=dep.trino.version -q -DforceStdout)
unzip -o -d target target/trino-git-$VERSION.zip
docker run \
  -d \
  --name trino \
  -e REPO_URL=https://github.com/nineinchnick/trino-git.git \
  -v "$PWD/target/trino-git-$VERSION:/usr/lib/trino/plugin/git" \
  -v "$PWD/catalog/git.properties:/etc/trino/catalog/git.properties" \
  -p 8080:8080 \
  trinodb/trino:$TRINO_VERSION
```

Connect to that server using:

```bash
docker exec -it trino trino --catalog git --schema default
```

# References

If you're looking to analyze the structure or contents of a Git repo, [gitbase](https://github.com/src-d/gitbase) could be more suitable for such task.
It could even work with Trino, since Trino has a [MySQL connector](https://trino.io/docs/current/connector/mysql.html).

If you also want to analyze Github issues, pull requests (with review comments) or workflow runs and jobs,
check out the Github connector in [trino-rest](https://github.com/nineinchnick/trino-rest).

This effort is inspired by [Acha](https://github.com/someteam/acha), to be able to calculate achievements based on contents of a Git repository using SQL.
