# Limitations

## Caching and Freshness

- Every worker clones `remote_clone` and `partial_clone` repositories into `git.cache-directory` and retains them on disk.
- Queries can observe data up to `git.fetch-interval` old unless `CALL git.system.refresh([schema])` is invoked.
- All tables read in one query share a single ref snapshot pinned on the coordinator on first read, so the coordinator keeps a clone of each queried repository as well.

## `local_direct` Repositories

- `local_direct` opens local repositories in place without cloning; the path must exist on every node that reads splits.
- Symbolic links and linked worktree `.git` pointer files are rejected in `local_direct` mode.
- Writes are rejected against branches currently checked out in non-bare `local_direct` repositories or linked worktrees.

## Filtered `partial_clone` Repositories

Filtered `partial_clone` repositories (including `local_direct` repositories configured with a partial clone filter or promisor remote) do not fetch omitted objects on demand.
Queries that require omitted objects fail with `NOT_SUPPORTED` instead of returning incomplete results:

- Tables: `objects`, `diff_stats`, `commit_stats`, `diffs`, `submodules`, `notes`, `trees.attributes`, `files` blob/attribute projections (`size`, `is_binary`, `contents`, `text`, `attributes`), non-blob-filtered `trees`/`files`, and `.mailmap`-dependent `idents`.
- Table functions: `diff`, `blame`, `grep`, `tree` (blob/attribute columns or non-blob filters), and `log` with `path` on non-blob filters.
- Scalar functions: `git.system.resolve_ref` with abbreviated SHAs, non-commit/non-tag full SHAs, or omitted trees.

## Shallow Clones

Shallow clones (`git.clone-depth` or `local_direct` repositories with shallow commits) impose the following constraints:

- `diff_stats`, `commit_stats`, `diffs`, `git.system.blame`, `files FOR TIMESTAMP AS OF` timestamps predating the shallow boundary, and indeterminate `is_ancestor`/`merge_base`/`describe` walks fail with `NOT_SUPPORTED`.
- On shallow boundary commits, `commits.parent_count` is `0` and `commits.is_merge` is `false`.
- `branches.ahead_of_head` and `branches.behind_head` return `NULL` when the commit walk reaches a shallow boundary.

## Scalar Function Execution Contexts

- Catalog-scoped scalar functions (`git.system.*`) require a pinned transaction snapshot.
- Worker-side per-row calls inherit the pinned snapshot from co-located `git` table splits; worker executions that cannot establish a pinned snapshot (such as after a remote exchange to a worker without a split for that schema, or over rows from another connector) fail with `NOT_SUPPORTED`.

## Writes and Push Semantics

- Writes require both `git.allow-writes=true` and repository `writable=true`.
- Writes are rejected on shallow or partial clones, on `remote_clone` refs outside `git.fetch-refspecs`, and under `RetryMode.RETRIES_ENABLED`.
- On `remote_clone` repositories, unpushed changes created with `SET SESSION git.push = false` (or `push => false`) are staged durably in an isolated coordinator staging repository and remain invisible to distributed read snapshots and object lookups until pushed atomically via `git.system.push`. On `local_direct` repositories (including managed repositories), writes immediately update local refs even when `push` is `false`.
- Atomic remote push batches cannot mix ref deletions with ref creates or updates; push deletions separately.
- Because Git's `receive-pack` protocol does not advertise arbitrary remote symbolic ref aliases, enforce matching server-side branch protection rules alongside `git.protected-branches`.
