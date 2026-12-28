# Writes, Procedures, and Dynamic Schemas

Write operations and dynamic schema DDL are disabled by default.
To enable writes, set both catalog-level `git.allow-writes=true` and per-repository `writable=true` (via `git.writable=true`, `git.repositories-file`, or `CREATE SCHEMA ... WITH (writable = true)`).

All remote writes enforce compare-and-swap expected remote OID leases (`force-with-lease` semantics; never blind force), protected-branch rules (`git.protected-branches`), and optional branch ACL rules (`git.branch-access-control-file`).

## Session Properties

Configure per-session write behavior with `SET SESSION git.<property> = <value>`:

| Property                   | Type      | Description                                                                                                                                                           | Default                                             |
|----------------------------|-----------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------|
| `branch`                   | `varchar` | Target branch for write operations (short name or `refs/heads/...`).                                                                                                  | Repository symbolic `HEAD` branch                   |
| `commit_message`           | `varchar` | Commit message for write operations (required unless `git.allow-auto-commit-message=true`).                                                                           | `NULL`                                              |
| `author_name`              | `varchar` | Commit author name.                                                                                                                                                   | Trino session user                                  |
| `author_email`             | `varchar` | Commit author email.                                                                                                                                                  | Rendered `git.author-email-template`                |
| `push`                     | `boolean` | Push commits and ref updates atomically to the remote with expected-OID leases. Set `false` to stage local commits on the coordinator before calling `git.system.push`. | `true` for remote repos, `false` for `local_direct` |
| `allow_empty_commit`       | `boolean` | Allow creating a commit with no tree changes.                                                                                                                         | `false`                                             |
| `create_branch_if_missing` | `boolean` | Create the target branch if it does not exist yet.                                                                                                                    | `false`                                             |
| `allow_force_update`       | `boolean` | Allow non-fast-forward ref updates and force-with-lease pushes when `git.allow-force-push=true`.                                                                      | `false`                                             |

## SQL DML

### `branches` (`INSERT`, `UPDATE`, `DELETE`, `MERGE`)

- `INSERT INTO git.default.branches (name, object_id)` creates new branches (short names or `refs/heads/...`) and fails if a branch already exists.
- `UPDATE git.default.branches SET object_id = ... WHERE ...` advances branches fast-forward only unless both `git.allow-force-push=true` and `SET SESSION git.allow_force_update = true` are set.
- `DELETE FROM git.default.branches WHERE ...` deletes matching branches atomically while enforcing `git.protected-branches`.

### `tags` (`INSERT`, `UPDATE`, `DELETE`, `MERGE`)

- `INSERT INTO git.default.tags (name, object_id[, message, tagger_name, tagger_email, tag_time])` creates lightweight tags (`message IS NULL`) or annotated tags (`message IS NOT NULL`).
- `UPDATE` is rejected unless both `git.allow-force-push=true` and `SET SESSION git.allow_force_update = true` are set.
- `DELETE FROM git.default.tags WHERE ...` deletes matching tags atomically.

### `notes` (`INSERT`, `UPDATE`, `DELETE`, `MERGE`)

- Mutates `NoteMap` entries (`note_ref` defaults to `refs/notes/commits`) and creates a commit on each modified `refs/notes/*` ref (respecting `git.commit_message` and `git.allow-auto-commit-message`).
- Only commit-backed (or new) notes refs are supported.
- For `remote_clone` repositories, include `+refs/notes/*:refs/notes/*` in `git.fetch-refspecs`.

### `files` (`INSERT`, `UPDATE`, `DELETE`, `MERGE`)

Each non-empty DML statement produces one atomic Git commit on `git.branch` (or symbolic `HEAD`) with `git.commit_message` and compare-and-swap ref updates:

```sql
CALL git.system.create_branch('default', 'bot/bump-versions');

SET SESSION git.branch = 'refs/heads/bot/bump-versions';
SET SESSION git.commit_message = 'Bump dependency versions';

UPDATE git.default.files
SET text = replace(text, '<version>1.0</version>', '<version>2.0</version>')
WHERE path LIKE '%/pom.xml';
```

- Supports `path`, `mode` (`100644`/`100755`/`120000`), `file_mode` (`file`/`executable`/`symlink`), binary `contents`, and UTF-8 `text`.
- Renames, path swaps, and mode-only updates preserve existing blob objects.
- Zero-row statements are no-ops and do not create a commit. Statements that leave the tree unchanged require `SET SESSION git.allow_empty_commit = true`.
- Creating a missing branch (`create_branch_if_missing = true`) starts from an empty tree (orphan commit).
- Historical `FOR VERSION AS OF` / `FOR TIMESTAMP AS OF` snapshots, non-UTF-8 raw filenames, submodules (`160000`), and `UPDATE`/`DELETE`/`MERGE` on a `remote_clone` branch with unpushed pending writes are rejected.

### `objects` and `commits` (`INSERT` only, plumbing)

- `INSERT INTO git.default.objects (contents)` (or `(text)`) writes blobs directly to the object database.
- `INSERT INTO git.default.commits (tree_id, parents, message, ...)` creates orphan (`ARRAY[]`), single-parent, or merge commits directly.
- Standard SQL `INSERT` returns row counts only (not generated object IDs). Blob IDs are deterministic SHA-1 hashes matching `git hash-object`; commit IDs are deterministic when author/committer fields and timestamps are specified explicitly and `git.include-query-id-trailer=false`.
- Because Git cannot push unreferenced objects without a ref, `remote_clone` repositories require `SET SESSION git.push = false` (staging objects locally until a subsequent branch or tag write references and pushes them). `local_direct` repositories write directly into the local object database.

## Procedures (`git.system`)

### Cache Refresh

- `CALL git.system.refresh([schema_name])` - forces every node to fetch new commits on the next read without waiting for `git.fetch-interval`. Pass a schema name (such as `CALL git.system.refresh('default')`) to refresh a single repository.

### Write and Workflow Procedures

Available when `git.allow-writes=true` and repository `writable=true` are enabled.
All workflow procedures execute on the coordinator under the repository lock.

| Procedure                                                                                         | Purpose                                                                                                                               | Required Table Privileges                             |
|---------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------|
| `git.system.commit_file(schema, branch, path, content, message[, mode => '100644', push => ...])` | Upserts a UTF-8 file on `branch` in one atomic commit                                                                                 | `INSERT` + `UPDATE` on `files`                        |
| `git.system.delete_file(schema, branch, path, message[, push => ...])`                            | Deletes an existing file on `branch` in one atomic commit                                                                             | `DELETE` on `files`                                   |
| `git.system.create_branch(schema, branch[, from_ref => 'HEAD', push => ...])`                     | Creates a new branch pointing to `from_ref`                                                                                           | `INSERT` on `branches`                                |
| `git.system.delete_branch(schema, branch[, force => false, push => ...])`                         | Deletes a branch (`force => true` required if unmerged into `HEAD`; always enforces protected branches)                               | `DELETE` on `branches`                                |
| `git.system.create_tag(schema, tag[, target_ref => 'HEAD', message => NULL, push => ...])`        | Creates a lightweight (`message IS NULL`) or annotated tag                                                                            | `INSERT` on `tags`                                    |
| `git.system.merge(schema, source_ref, target_branch[, strategy => 'recursive', fast_forward => 'allow', message => NULL, push => ...])` | In-core fast-forward or 3-way merge (`recursive`, `resolve`, `ours`, `theirs`; `fast_forward`: `allow`, `only`, `no`). Conflicts fail with `GIT_MERGE_CONFLICT` listing unmerged paths. | `UPDATE` on `branches` |
| `git.system.cherry_pick(schema, commit_id, target_branch[, push => ...])`                         | Applies a non-merge commit onto `target_branch` via in-core 3-way merge                                                               | `UPDATE` on `branches`                                |
| `git.system.revert(schema, commit_id, target_branch[, push => ...])`                              | Reverts a non-merge commit onto `target_branch` via in-core 3-way merge                                                               | `UPDATE` on `branches`                                |
| `git.system.push(schema[, ref => NULL, force_with_lease => false])`                               | Atomically pushes staged (`push => false`) refs with expected-OID leases (`force_with_lease => true` requires `git.allow-force-push=true` and `SET SESSION git.allow_force_update = true`) | `INSERT`/`UPDATE`/`DELETE` on each pending ref's table |
| `git.system.gc(schema[, prune_now => false])`                                                     | Runs repository garbage collection and builds commit-graph and pack bitmap indexes (rejected while pending writes, staging refs, or active pinned snapshots exist) | `OWNERSHIP` on `objects` |

When `push` is omitted or `NULL`, procedures default to the `git.push` session property (`true` on `remote_clone`, `false` on `local_direct`).
Trino `CALL` statements cannot mix positional and named arguments; use all positional or all named (`arg => value`) arguments.

## Dynamic Repository DDL (`CREATE SCHEMA` / `DROP SCHEMA`)

When `git.allow-writes=true` is enabled, operators can register and remove repository schemas at runtime without restarting Trino:

```sql
-- Initialize a new managed bare repository under <git.cache-directory>/catalogs/<catalog>-<12-hex-hash>/managed/
CREATE SCHEMA git.sandbox WITH (default_branch = 'main', protected_branches = ARRAY['release/*']);

-- Register an external remote repository referencing a named credential profile from git.repositories-file
CREATE SCHEMA git.service_b WITH (
  url = 'https://github.com/org/service-b.git',
  credential_profile = 'github',
  clone_mode = 'remote_clone',
  writable = true
);

-- Inspect reproducible registration properties
SHOW CREATE SCHEMA git.service_b;

-- Drop a managed schema (deletes its managed bare repository from disk once active reader leases close)
DROP SCHEMA git.sandbox CASCADE;

-- Drop an external schema (unregisters it without deleting the external/remote repository)
DROP SCHEMA git.service_b CASCADE;
```

`DROP SCHEMA` requires `CASCADE` (non-empty schemas cannot be dropped without it), refuses to drop statically configured schemas, and fails with `GIT_CONFLICT` while unpushed pending writes exist (push pending changes first).
For managed repositories, `DROP SCHEMA ... CASCADE` permanently removes the managed bare repository directory on disk after active reader leases finish; for external `url` or `local_path` schemas, it only unregisters the schema and leaves the underlying repository untouched.

### Schema Properties

Managed repositories (when neither `url` nor `local_path` is provided) default to `writable = true`, `clone_mode = 'local_direct'`, and `default_branch = 'main'`.
External registrations (`url` or `local_path`) inherit the catalog's `git.writable` setting when `writable` is omitted.

| Property             | Description                                                                                                                                                 |
|----------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `url`                | Remote repository URL (query strings, fragments, and embedded credentials are rejected for dynamic registrations)                                           |
| `local_path`         | Existing absolute local repository path (requires `file` in `git.allowed-schemes`; cannot overlap the catalog's managed repository directory)               |
| `writable`           | Per-repository writable flag (defaults to `true` for managed repositories, or `git.writable` for external registrations)                                    |
| `clone_mode`         | `remote_clone`, `local_direct`, or `partial_clone` (defaults to `local_direct` for managed repositories and `local_path`, or `git.clone-mode` for `url`)    |
| `default_branch`     | Initial default branch name (managed repositories only; defaults to `main`)                                                                                 |
| `credential_profile` | Named credential profile from `git.repositories-file` (defaults to `'none'` / anonymous; named profiles must declare matching `allowedUrlPrefixes`; raw secrets are never accepted in SQL DDL) |
| `protected_branches` | `ARRAY(varchar)` of branch glob patterns                                                                                                                    |
| `fetch_refspecs`     | `ARRAY(varchar)` of fetch refspecs                                                                                                                          |
| `fetch_interval`     | Fetch interval duration string                                                                                                                              |
| `clone_depth`        | Shallow clone depth                                                                                                                                         |
| `filter`             | Partial clone filter spec                                                                                                                                   |

Dynamic schemas persist atomically per catalog to `git.registry-file` (default `<git.cache-directory>/catalogs/<catalog>-<12-hex-hash>/.trino-repositories.json`) and propagate non-secret repository metadata to workers inside `GitSplit`.

Managed bare repositories are stored on the coordinator and pin read splits to the coordinator node (`isRemotelyAccessible() == false`).
On multi-node clusters with `node-scheduler.include-coordinator=false`, either enable `node-scheduler.include-coordinator=true` or mount a shared filesystem at `git.cache-directory` across all nodes and set `git.shared-managed-storage=true`.
