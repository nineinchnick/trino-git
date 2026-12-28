Trino git Connector
===================

[![Build Status](https://github.com/nineinchnick/trino-git/actions/workflows/release.yaml/badge.svg)](https://github.com/nineinchnick/trino-git/actions/workflows/release.yaml)

A [Trino](https://trino.io/) connector for querying and mutating Git repositories with SQL.
Please keep in mind that this connector is not production ready and was created for tests and experimentation.
It exposes commits, diffs, trees, file snapshots (with SQL time travel), branches, tags, notes, submodules, reflog, table and scalar functions (`log`, `diff`, `blame`, `tree`, `grep`, ancestry/revision helpers), optional SQL DML and Git workflow procedures, dynamic repository DDL, branch access control, SSH signing/verification, and OpenTelemetry tracing.

# Quick Start

Run a Docker container with the connector and the latest release:

```bash
VERSION=$(curl -fsSL https://api.github.com/repos/nineinchnick/trino-git/releases/latest | sed -n 's/.*"tag_name": *"v\([^"]*\)".*/\1/p')
docker run \
  -d \
  --name trino-git \
  -e REPO_URL=https://github.com/nineinchnick/trino-rest.git \
  -p 8080:8080 \
  nineinchnick/trino-git:$VERSION
```

Connect with the bundled Trino CLI (or any SQL client at `http://localhost:8080`):

```bash
docker exec -it trino-git trino --catalog git --schema default
```

Example query to see the top contributors by commit count and lines changed:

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

# Installation

Download the ZIP package of the [latest release](https://github.com/nineinchnick/trino-git/releases/latest), unzip it, and copy `trino-git-<version>` as `plugin/git` on every node in your Trino cluster:

```bash
VERSION=$(curl -fsSL https://api.github.com/repos/nineinchnick/trino-git/releases/latest | sed -n 's/.*"tag_name": *"v\([^"]*\)".*/\1/p')
curl -fsSLO https://github.com/nineinchnick/trino-git/releases/download/v$VERSION/trino-git-$VERSION.zip
unzip trino-git-$VERSION.zip
cp -r trino-git-$VERSION ${TRINO_HOME}/plugin/git
```

Create a catalog properties file such as `etc/catalog/git.properties`:

```properties
connector.name=git
git.url=https://github.com/nineinchnick/trino-git.git
```

After restarting Trino, the `git` catalog exposes the repository under the `default` schema.

# Documentation

| Guide                                                          | Contents                                                                                                                            |
|----------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------|
| [Configuration](docs/configuration.md)                         | Catalog properties, `git.repositories-file` JSON profiles, authentication (HTTPS/SSH/proxy), storage modes, and tuning              |
| [Tables and Filtering](docs/tables.md)                         | All 15 repository tables, `system.repositories`, SQL time travel (`FOR VERSION/TIMESTAMP AS OF`), and predicate/limit pushdown      |
| [Functions](docs/functions.md)                                 | Table functions (`log`, `diff`, `blame`, `tree`, `grep`) and scalar functions (stateless helpers and `git.system.*` graph helpers)  |
| [Writes, Procedures, and Dynamic Schemas](docs/writes.md)      | Session properties, SQL DML (`files`, `branches`, `tags`, `notes`, `objects`, `commits`), workflow procedures, and `CREATE/DROP SCHEMA` |
| [Security, Signing, and Tracing](docs/security.md)             | `git.security`, `git.branch-access-control-file`, credential isolation, SSH commit/tag signing & verification, and OpenTelemetry    |
| [Limitations](docs/limitations.md)                             | Caching, `local_direct`, filtered `partial_clone`, shallow clones, scalar execution contexts, and write/push constraints            |

# Build

Run all tests (requires `ssh-keygen` on `PATH` for SSH transport and signing tests):

```bash
./mvnw test
```

Build the plugin ZIP package (`target/trino-git-<version>.zip`):

```bash
./mvnw clean package -DskipTests
```

# Deploy

Run Trino with a locally built plugin and `catalog/git.properties`:

```bash
VERSION=$(./mvnw help:evaluate -Dexpression=project.version -q -DforceStdout)
TRINO_VERSION=$(./mvnw help:evaluate -Dexpression=dep.trino.version -q -DforceStdout)
unzip -o -d target target/trino-git-$VERSION.zip
docker run \
  -d \
  --name trino \
  -e REPO_URL=https://github.com/nineinchnick/trino-git.git \
  --tmpfs /var/cache/trino-git:uid=1000,gid=1000,mode=0700 \
  -v "$PWD/target/trino-git-$VERSION:/usr/lib/trino/plugin/git" \
  -v "$PWD/catalog/git.properties:/etc/trino/catalog/git.properties" \
  -p 8080:8080 \
  trinodb/trino:$TRINO_VERSION
```

Connect using:

```bash
docker exec -it trino trino --catalog git --schema default
```

# References

If you're looking to analyze the structure or contents of a Git repo, [gitbase](https://github.com/src-d/gitbase) could be more suitable for such task.
It could even work with Trino, since Trino has a [MySQL connector](https://trino.io/docs/current/connector/mysql.html).

If you also want to analyze GitHub issues, pull requests (with review comments), or workflow runs and jobs, check out the GitHub connector in [trino-rest](https://github.com/nineinchnick/trino-rest).

This effort is inspired by [Acha](https://github.com/someteam/acha), to calculate achievements based on contents of a Git repository using SQL.
