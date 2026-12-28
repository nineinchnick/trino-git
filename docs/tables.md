# Tables and Filtering

Every configured repository schema exposes the tables below.
Commit-based tables (`commits`, `commit_stats`, `diff_stats`, `diffs`, `trees`, `submodules`) read every commit reachable from any fetched ref (`HEAD`, branches, and tags).
All tables read within a single query share the same coordinator-pinned ref snapshot.

## `branches`

Branches of the repository (`refs/heads/*`).

| Column          | Type      | Description                                                       |
|-----------------|-----------|-------------------------------------------------------------------|
| `object_id`     | `varchar` | ID of the commit the branch points to                             |
| `name`          | `varchar` | Full ref name, such as `refs/heads/main`                          |
| `is_merged`     | `boolean` | Whether the branch is merged into `HEAD`                          |
| `short_name`    | `varchar` | Branch name without the `refs/heads/` prefix                      |
| `is_head`       | `boolean` | Whether symbolic `HEAD` points to this branch                     |
| `ahead_of_head` | `integer` | Commits reachable from this branch but not from `HEAD`            |
| `behind_head`   | `integer` | Commits reachable from `HEAD` but not from this branch            |

## `commits`

| Column                        | Type                                     | Description                                                                                                                    |
|-------------------------------|------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------|
| `object_id`                   | `varchar`                                | Commit ID                                                                                                                      |
| `author_name`                 | `varchar`                                | Author name                                                                                                                    |
| `author_email`                | `varchar`                                | Author email                                                                                                                   |
| `committer_name`              | `varchar`                                | Committer name                                                                                                                 |
| `committer_email`             | `varchar`                                | Committer email                                                                                                                |
| `message`                     | `varchar`                                | Full commit message                                                                                                            |
| `parents`                     | `array(varchar)`                         | Parent commit IDs                                                                                                              |
| `tree_id`                     | `varchar`                                | Root tree ID                                                                                                                   |
| `commit_time`                 | `timestamp(0) with time zone`            | Commit timestamp in the committer's time zone                                                                                  |
| `author_time`                 | `timestamp(0) with time zone`            | Original authorship timestamp in the author's time zone (differs from `commit_time` after rebase or cherry-pick)               |
| `subject`                     | `varchar`                                | First paragraph of the commit message joined with spaces                                                                       |
| `parent_count`                | `integer`                                | Number of parent commits                                                                                                       |
| `is_merge`                    | `boolean`                                | Whether the commit has more than one parent                                                                                    |
| `encoding`                    | `varchar`                                | Declared or default (`UTF-8`) character encoding of the commit message                                                         |
| `trailers`                    | `array(row(key varchar, value varchar))` | Structured key-value trailers parsed from the commit footer                                                                    |
| `is_signed`                   | `boolean`                                | Whether the commit contains a cryptographic signature                                                                          |
| `signature_type`              | `varchar`                                | Signature format (`gpg`, `ssh`, `x509`, `unknown`), or `NULL` if unsigned                                                      |
| `signature`                   | `varchar`                                | Raw cryptographic signature payload, `NULL` if unsigned                                                                        |
| `author_tz_offset_minutes`    | `integer`                                | Raw author timezone offset in minutes                                                                                          |
| `committer_tz_offset_minutes` | `integer`                                | Raw committer timezone offset in minutes                                                                                       |

Out-of-range time zone offsets found in historical repositories (such as `+5000`) are read as UTC.

## `commit_stats`

The original ten columns of `commits` (`object_id` through `author_time`), plus per-commit diff totals computed in a single pass without joining `diff_stats`:

| Column             | Type             | Description                                                               |
|--------------------|------------------|---------------------------------------------------------------------------|
| `added_lines`      | `bigint`         | Total added lines across changed text files                               |
| `deleted_lines`    | `bigint`         | Total deleted lines across changed text files                             |
| `changed_files`    | `bigint`         | Number of changed files                                                   |
| `similarity_score` | `double`         | Average similarity score for renames/copies, `NULL` if none               |
| `change_types`     | `array(varchar)` | Change type of each changed file in the commit (duplicates preserved)     |

## `diff_stats`

Files changed in every commit compared with its first parent, with rename detection.
Merge commits compare only against their first parent (like `git log -p --first-parent`), and root commits compare against an empty tree.
Copies are reported only when a file moves to multiple paths in the same commit: one is reported as `renamed` and the rest as `copied`.

| Column             | Type      | Description                                                    |
|--------------------|-----------|----------------------------------------------------------------|
| `commit_id`        | `varchar` | Commit ID                                                      |
| `old_commit_id`    | `varchar` | First parent commit ID, `NULL` for a root commit               |
| `object_id`        | `varchar` | New blob ID, `NULL` for a deleted file                         |
| `old_object_id`    | `varchar` | Old blob ID, `NULL` for an added file                          |
| `path_name`        | `varchar` | New file path, `NULL` for a deleted file                       |
| `old_path_name`    | `varchar` | Old file path, `NULL` for an added file                        |
| `change_type`      | `varchar` | One of `added`, `modified`, `deleted`, `renamed`, `copied`     |
| `similarity_score` | `integer` | Similarity score (`0` to `100`) for renames and copies         |
| `added_lines`      | `integer` | Added lines, `NULL` for binary files                           |
| `deleted_lines`    | `integer` | Deleted lines, `NULL` for binary files                         |

## `diffs`

Unified diff patches and structured hunks per changed file in each commit, split in parallel by commit.

| Column             | Type                                                                                     | Description                                               |
|--------------------|------------------------------------------------------------------------------------------|-----------------------------------------------------------|
| `commit_id`        | `varchar`                                                                                | Commit ID                                                 |
| `old_commit_id`    | `varchar`                                                                                | First parent commit ID, `NULL` for a root commit          |
| `object_id`        | `varchar`                                                                                | New blob ID, `NULL` for a deleted file                    |
| `old_object_id`    | `varchar`                                                                                | Old blob ID, `NULL` for an added file                     |
| `path_name`        | `varchar`                                                                                | New file path, `NULL` for a deleted file                  |
| `old_path_name`    | `varchar`                                                                                | Old file path, `NULL` for an added file                   |
| `change_type`      | `varchar`                                                                                | One of `added`, `modified`, `deleted`, `renamed`, `copied`|
| `similarity_score` | `integer`                                                                                | Similarity score (`0` to `100`) for renames and copies    |
| `patch`            | `varchar`                                                                                | Unified diff text bounded by `git.max-patch-bytes`        |
| `is_truncated`     | `boolean`                                                                                | Whether `patch` was truncated at `git.max-patch-bytes`    |
| `hunks`            | `array(row(old_start integer, old_lines integer, new_start integer, new_lines integer))` | Structured hunk line ranges parsed from the diff          |

## `files`

Current file tree snapshot at a single commit (default `HEAD`), avoiding full-history scans of `trees`.

Supports SQL time travel via:

- `FOR VERSION AS OF '<ref-or-sha>'` following `gitrevisions` precedence (exact ref name, `refs/tags/<name>`, `refs/heads/<name>`, `refs/remotes/<name>`, then reachable full or abbreviated commit SHAs).
- `FOR TIMESTAMP AS OF <timestamp-or-date>` following `HEAD`'s first-parent mainline history (`DATE` and `TIMESTAMP` without time zone use the Trino session time zone).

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
| `mode`       | `varchar`               | Raw octal file mode, such as `100644`                                                           |
| `object_id`  | `varchar`               | Blob ID or submodule commit ID                                                                  |
| `size`       | `bigint`                | Uncompressed blob size in bytes, `NULL` for submodules                                          |
| `is_binary`  | `boolean`               | Whether the blob appears binary, `NULL` for submodules                                          |
| `contents`   | `varbinary`             | Raw file bytes, `NULL` for submodules or blobs exceeding `git.max-blob-size`                    |
| `text`       | `varchar`               | UTF-8 decoded text, `NULL` for submodules, binary blobs, or blobs exceeding `git.max-blob-size` |
| `attributes` | `map(varchar, varchar)` | Git attributes from `.gitattributes`                                                            |
| `depth`      | `integer`               | Number of parent directories                                                                    |

## `trees`

All files and directories in every commit. Directories appear before their contents.

| Column       | Type                    | Description                                                                                    |
|--------------|-------------------------|------------------------------------------------------------------------------------------------|
| `commit_id`  | `varchar`               | Commit ID                                                                                      |
| `file_mode`  | `varchar`               | One of `file`, `executable`, `symlink`, `submodule`, `directory`                               |
| `mode`       | `varchar`               | Raw octal file mode (same as `git ls-tree`)                                                    |
| `object_id`  | `varchar`               | Blob ID, directory tree ID, or submodule commit ID                                             |
| `file_name`  | `varchar`               | File name                                                                                      |
| `path_name`  | `varchar`               | Full file path                                                                                 |
| `attributes` | `map(varchar, varchar)` | Git attributes from `.gitattributes` (`true`/`false` for set/unset attributes)                 |
| `depth`      | `integer`               | Number of parent directories                                                                   |

## `objects`

Contents and metadata of blobs reachable from any branch or tag.
Loose and whole packed blobs stream `size`, `is_binary`, and `line_count` without inflating full payloads; JGit materializes packed delta blobs when reading stream contents or validating selected object IDs.

| Column       | Type        | Description                                                                                 |
|--------------|-------------|---------------------------------------------------------------------------------------------|
| `object_id`  | `varchar`   | Blob ID                                                                                     |
| `contents`   | `varbinary` | File contents, `NULL` for blobs too large to load (over 50 MB by default)                   |
| `size`       | `bigint`    | Uncompressed blob size in bytes                                                             |
| `is_binary`  | `boolean`   | Whether the blob appears binary based on an 8 KB header probe                               |
| `line_count` | `integer`   | Number of lines in a text blob, `NULL` for binary blobs                                     |
| `text`       | `varchar`   | UTF-8 decoded text contents, `NULL` for binary blobs or blobs exceeding `git.max-blob-size` |

## `tags`

| Column         | Type                          | Description                                                                |
|----------------|-------------------------------|----------------------------------------------------------------------------|
| `object_id`    | `varchar`                     | Object ID the tag points to (tag object, commit, tree, or blob)            |
| `commit_id`    | `varchar`                     | Tagged commit ID, `NULL` if the tag points to a tree or blob               |
| `name`         | `varchar`                     | Full ref name, such as `refs/tags/v1.0`                                    |
| `tag_time`     | `timestamp(0) with time zone` | Timestamp of an annotated tag, `NULL` for lightweight tags                 |
| `is_annotated` | `boolean`                     | Whether the tag is an annotated tag object                                 |
| `target_type`  | `varchar`                     | Git object type of the tagged target (`commit`, `tree`, `blob`, `tag`)     |
| `tagger_name`  | `varchar`                     | Tagger name for annotated tags, `NULL` otherwise                           |
| `tagger_email` | `varchar`                     | Tagger email for annotated tags, `NULL` otherwise                          |
| `message`      | `varchar`                     | Message of an annotated tag, `NULL` for lightweight tags                   |
| `is_signed`    | `boolean`                     | Whether an annotated tag contains a cryptographic signature                |
| `signature`    | `varchar`                     | Raw cryptographic signature payload of an annotated tag, `NULL` if unsigned|

## `refs`

All fetched references (`HEAD`, branches, tags, remotes, notes, pull/merge requests, replace refs, and symbolic refs).

| Column             | Type      | Description                                                                      |
|--------------------|-----------|----------------------------------------------------------------------------------|
| `name`             | `varchar` | Full ref name, such as `HEAD` or `refs/heads/main`                               |
| `ref_type`         | `varchar` | Namespace: `head`, `branch`, `tag`, `remote`, `note`, `pull`, `replace`, `other` |
| `object_id`        | `varchar` | Direct object ID, `NULL` for unborn refs                                         |
| `peeled_object_id` | `varchar` | Peeled target object ID after dereferencing tag objects, `NULL` for unborn refs  |
| `target_type`      | `varchar` | Git object type of the peeled target (`commit`, `tree`, `blob`, `tag`)           |
| `is_symbolic`      | `boolean` | Whether the ref is symbolic                                                      |
| `symbolic_target`  | `varchar` | Symbolic target ref name, `NULL` if not symbolic                                 |

## `idents`

Authors and committers grouped into people: names sharing an email and emails sharing a name belong to the same person, transitively.
Identities are mapped through `.mailmap` from `HEAD` first (like `git shortlog`), making the mapped identity primary; otherwise the alphabetically first name and email become primary.

| Column         | Type             | Description                          |
|----------------|------------------|--------------------------------------|
| `email`        | `varchar`        | Primary email                        |
| `name`         | `varchar`        | Primary name                         |
| `extra_emails` | `array(varchar)` | Other emails used by the same person |
| `extra_names`  | `array(varchar)` | Other names used by the same person  |

## `submodules`

Submodule definitions parsed from `.gitmodules` (up to 1 MiB; malformed or oversized `.gitmodules` files are skipped while preserving gitlink entries) joined with `FileMode.GITLINK` tree entries per commit.

| Column                | Type      | Description                                                   |
|-----------------------|-----------|---------------------------------------------------------------|
| `commit_id`           | `varchar` | Commit ID                                                     |
| `name`                | `varchar` | Submodule name from `.gitmodules`, `NULL` for orphan gitlinks |
| `path`                | `varchar` | Submodule path in the repository tree                         |
| `url`                 | `varchar` | Sanitized submodule URL from `.gitmodules`, `NULL` if absent  |
| `branch`              | `varchar` | Tracked branch from `.gitmodules`, `NULL` if absent           |
| `submodule_commit_id` | `varchar` | Submodule commit ID from the gitlink entry, `NULL` if absent  |

## `notes`

Git notes stored under `refs/notes/*`.
For `remote_clone` repositories, include `+refs/notes/*:refs/notes/*` in `git.fetch-refspecs`.

| Column             | Type      | Description                                              |
|--------------------|-----------|----------------------------------------------------------|
| `note_ref`         | `varchar` | Full notes ref name, such as `refs/notes/commits`        |
| `target_object_id` | `varchar` | Annotated target object ID                               |
| `note_object_id`   | `varchar` | Note blob object ID                                      |
| `contents`         | `varchar` | UTF-8 note text, `NULL` if exceeding `git.max-blob-size` |

## `config`

Repository Git configuration entries with credentials, tokens, `http.*.extraHeader`, `http.cookieFile`, `http.proxy`, `remote.*.proxy`, `credential.*`, and URL userinfo/query parameters redacted.

| Column       | Type      | Description                                              |
|--------------|-----------|----------------------------------------------------------|
| `section`    | `varchar` | Config section name                                      |
| `subsection` | `varchar` | Config subsection name (sanitized), `NULL` for top-level |
| `name`       | `varchar` | Config key name                                          |
| `value`      | `varchar` | Redacted config value                                    |

## `reflog`

Local reflog entries (available in repositories with reflogs enabled, such as `local_direct` worktrees).

| Column          | Type                          | Description                                               |
|-----------------|-------------------------------|-----------------------------------------------------------|
| `ref_name`      | `varchar`                     | Full ref name, such as `HEAD` or `refs/heads/main`        |
| `entry_index`   | `integer`                     | Zero-based reverse chronological index (`0` is latest)    |
| `old_object_id` | `varchar`                     | Previous object ID                                        |
| `new_object_id` | `varchar`                     | New object ID                                             |
| `who_name`      | `varchar`                     | Person name recorded in the entry                         |
| `who_email`     | `varchar`                     | Person email recorded in the entry                        |
| `entry_time`    | `timestamp(0) with time zone` | Timestamp of the reflog entry                             |
| `comment`       | `varchar`                     | Reflog message                                            |

## `system.repositories`

Coordinator system table reporting live status and metadata for every configured repository schema (`SELECT * FROM git.system.repositories`):

| Column               | Type                          | Description                                                                                       |
|----------------------|-------------------------------|---------------------------------------------------------------------------------------------------|
| `schema_name`        | `varchar`                     | Configured schema name                                                                            |
| `url`                | `varchar`                     | Sanitized repository URL                                                                          |
| `mode`               | `varchar`                     | Storage mode: `remote_clone`, `local_direct`, or `partial_clone`                                  |
| `writable`           | `boolean`                     | Whether the repository is marked writable (writes also require catalog `git.allow-writes = true`) |
| `head_ref`           | `varchar`                     | Symbolic `HEAD` target ref name, `NULL` if detached, unborn, or not loaded                        |
| `head_commit_id`     | `varchar`                     | Commit ID pointed to by `HEAD`, `NULL` if unborn or not loaded                                    |
| `branch_count`       | `bigint`                      | Number of branches (`refs/heads/*`), `NULL` if not loaded                                         |
| `tag_count`          | `bigint`                      | Number of tags (`refs/tags/*`), `NULL` if not loaded                                              |
| `ref_count`          | `bigint`                      | Total number of refs, `NULL` if not loaded                                                        |
| `last_fetch_time`    | `timestamp(3) with time zone` | Time of the last successful fetch, `NULL` if never fetched                                        |
| `refresh_generation` | `bigint`                      | Current refresh generation for this repository                                                    |
| `cache_size_bytes`   | `bigint`                      | Disk size of the cached clone in bytes, `NULL` for `local_direct` or uncloned repos               |
| `status`             | `varchar`                     | Repository status: `ready`, `not_loaded`, or `error`                                              |
| `last_error`         | `varchar`                     | Last sanitized clone, fetch, or open error message, `NULL` if none                                |

## Filtering and Pushdown

The connector pushes down predicates (constants like `path_name = 'README.md'`, `object_id IN (...)`, and dynamic join filters) and `LIMIT` to skip unnecessary Git reads:

- **Commit selection:** `commits.object_id`, `commit_stats.object_id`, `trees.commit_id`, `diff_stats.commit_id`, `diffs.commit_id`, and `submodules.commit_id` read only the selected commits.
- **Time range:** `commits.commit_time` and `commit_stats.commit_time` skip commits outside the requested bounds.
- **Object selection:** `objects.object_id` reads only the selected objects in parallel chunks (objects do not need to be reachable from a branch or tag).
- **Path and prefix pruning:** `trees.path_name`, `files.path`, `diff_stats.path_name`, `diffs.path_name`, and `submodules.path` prune unrelated subtrees for exact paths and directory prefixes (`LIKE 'dir/%'`). `diff_stats.old_path_name` and `diffs.old_path_name` push down exact paths. Trino retains the residual filter because directories containing matching files and renames are also emitted.
- **Depth pruning:** `trees.depth` and `files.depth` upper bounds (including dynamic filters) prune deeper subdirectories.
- **Direct ref/type filters:** `branches.name`, `tags.name`, `refs.name`, `notes.note_ref`, `reflog.ref_name`, `diff_stats.change_type`, and `diffs.change_type`.
- **Early stop:** `LIMIT` stops scanning early (including lazy reflog loading) when no residual filter remains.
- **Statistics:** Lightweight table and column statistics allow Trino to reorder joins such as `commits JOIN trees`.
