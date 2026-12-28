# Functions

## Table Functions (`git.system`)

All table functions live in `git.system`, resolve refs against the transaction's pinned snapshot, enforce `SELECT` authorization on the underlying repository tables (`commits`, `diffs`, `files`) while rejecting unsupported row filters and column masks, and support column projection and `LIMIT` pushdown.

Downstream `WHERE` pushdown is supported on:

- `diff`: `path_name`, `old_path_name`, `change_type`
- `tree`: `path`, `depth`
- `grep`: `path`
- `log` and `blame`: `LIMIT` only

### `git.system.log(schema, from_ref, to_ref, first_parent, path, max_count)`

Walks commit history (`from_ref..to_ref`, defaulting to `to_ref = 'HEAD'`, `first_parent = false`), returning all `commits` columns with original parent metadata plus 1-based `commit_order`.

```sql
SELECT commit_order, object_id, subject
FROM TABLE(git.system.log(
    schema => 'default',
    from_ref => 'v1.0',
    to_ref => 'main',
    first_parent => true,
    max_count => 20));
```

### `git.system.diff(schema, from_ref, to_ref, three_dot, detect_renames, include_patch)`

Diffs two refs (or `merge_base(from_ref, to_ref)..to_ref` when `three_dot => true`), returning the `diffs` schema with `old_commit_id` set to the compared base commit or merge base.
When `include_patch => false`, `patch` is `''`, `is_truncated` is `false`, and `hunks` is `[]`.

```sql
SELECT path_name, change_type, patch
FROM TABLE(git.system.diff(
    schema => 'default',
    from_ref => 'main',
    to_ref => 'feature',
    three_dot => true));
```

### `git.system.blame(schema, path, ref, follow_renames, ignore_whitespace)`

Returns line-by-line authorship (`line_number`, `commit_id`, `original_path`, `original_line_number`, `author_name`, `author_email`, `author_time`, `line_content`) for a text file.
Enforces `git.max-blob-size` across both the target revision and historical revisions inspected by blame, within a cumulative historical blob budget.

```sql
SELECT line_number, author_name, original_path, line_content
FROM TABLE(git.system.blame(schema => 'default', path => 'README.md', ref => 'HEAD'));
```

### `git.system.tree(schema, ref, path_prefix, recursive)`

Lists tree entries at `ref` (`path`, `file_name`, `file_mode`, `mode`, `object_id`, `size`, `is_binary`, `attributes`, `depth`).
Quote `"RECURSIVE"` (uppercase) when passing it by name because `RECURSIVE` is a Trino SQL keyword, or pass arguments positionally.

```sql
SELECT path, file_mode, size
FROM TABLE(git.system.tree(schema => 'default', ref => 'v1.0', path_prefix => 'src', "RECURSIVE" => false));
```

### `git.system.grep(schema, pattern, ref, path_glob, ignore_case, max_matches_per_file)`

Runs a lazily split, parallelized regular expression search across text files up to `git.max-blob-size`, skipping binary files (`path`, `object_id`, `line_number`, `line_content`, `matched_text`).

- Uses Java `Pattern` syntax (max length `4096`) guarded by a `1,000,000` character-probe limit per line against excessive backtracking.
- Emits the first match per line up to `max_matches_per_file` (default `100`, range `1..100000`).
- `path_glob` uses a linear-time non-backtracking Unicode code-point matcher supporting `*`, `**`, `?`, and `[...]`.

```sql
SELECT path, line_number, matched_text, line_content
FROM TABLE(git.system.grep(
    schema => 'default',
    pattern => 'TODO|FIXME',
    path_glob => 'src/**/*.java',
    ignore_case => true));
```

## Scalar Functions

### Stateless Functions

Registered globally by the plugin:

| Function                             | Description                                                                                            |
|--------------------------------------|--------------------------------------------------------------------------------------------------------|
| `git_subject(message)`               | Extracts the first paragraph of a commit message joined with spaces                                    |
| `git_parse_trailers(message)`        | Parses structured `array(row(key varchar, value varchar))` trailers from a commit message footer       |
| `git_short_id(object_id[, length])`  | Abbreviates a 40-character hex object ID to lowercase hex (`length` `4..40`, default `7`)              |
| `git_valid_object_id(value)`         | Returns `true` when `value` is a 40-character hexadecimal Git object ID                                |

### Catalog-Scoped Functions (`git.system`)

| Function                                                      | Description                                                                                                                                                       |
|---------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `git.system.is_ancestor(schema, ancestor_ref, descendant_ref)`| Returns `true` if `ancestor_ref` is an ancestor of (or equal to) `descendant_ref`                                                                                 |
| `git.system.merge_base(schema, ref1, ref2)`                   | Returns the best common ancestor commit ID, or `NULL` for unrelated histories                                                                                     |
| `git.system.resolve_ref(schema, revstr)`                      | Resolves refs, reachable full/abbreviated SHAs, `~N`/`^N`, `^{type}` (including `^{object}`), and `rev:path`, returning `NULL` if unresolved                      |
| `git.system."describe"(schema, ref)`                          | Describes `ref` from the nearest reachable annotated tag (`<tag>` or `<tag>-<n>-g<sha>`), or `NULL` if none is reachable. Alias: `git.system.git_describe`        |
| `git.system.verify_signature(schema, ref_or_oid)`             | Verifies the cryptographic signature of a commit or annotated tag (`good`, `bad`, `expired`, `unsigned`, `unconfigured`, `unsupported_format`, `unsupported_object`), or `NULL` if `ref_or_oid` does not resolve |

Quote `"describe"` or use `git.system.git_describe` because `DESCRIBE` is a Trino SQL keyword.

**Execution and caching model:**

- Repository refs, bounded reachability/ancestry indexes, and scalar results are cached in node-level weight-bounded caches (cleaned up per query on the coordinator and expired by TTL on workers).
- Literal calls evaluate on the coordinator against the transaction's pinned snapshot (preserved across explicit multi-statement transactions).
- Per-row calls executed on workers alongside a co-located `git` table scan inherit the coordinator-pinned snapshot from the split. Worker executions that cannot establish a pinned snapshot (for example, after a remote exchange to a worker without a split for that schema, or over rows from another connector) fail with `NOT_SUPPORTED`.
- On filtered partial clones, `resolve_ref` rejects abbreviated SHAs, non-commit/non-tag full SHAs, and paths requiring omitted trees with `NOT_SUPPORTED`.
- Authorization is controlled at the catalog function level (`EXECUTE` on `git.system.*`). Multi-repository catalogs with per-repository access boundaries should restrict `EXECUTE` or isolate sensitive repositories into separate catalogs.
