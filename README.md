# Blackbox

Blackbox is a self-hosted log store for a Docker server: it collects every container's output, keeps it in Postgres for 30 days, and makes it searchable from a command line and an authenticated API.

## Features

- **Every container, nothing to set up.** Blackbox reads each container's log from Docker, so a project doesn't have to change anything to be collected. A container opts out with the label `com.mobasity.logs=off`.
- **Logs survive the container.** Lines are kept after a container is replaced or removed, for 30 days or until they take 1 GB, oldest first.
- **Structured where it can be.** JSON lines, Go's `slog` text format and Go's `log` package are read into a level, a message and fields where they have them. Anything else is kept as plain text. Common secrets (bearer tokens, passwords in URLs, authorization and cookie headers, and fields named like passwords, secrets, tokens or API keys) are redacted before a line is stored.
- **Search.** Find lines by time, project, service, container, version, level, stream, text or field, and read the lines around any line, for a stack trace after a panic.
- **Repeated errors.** Error and warning lines are counted per project per hour or day, and grouped by fingerprint: the message with its ids and numbers taken out, so the same problem counts once however often it repeats.
- **It says what it missed.** Lines that were lost, or may have been, are recorded as gaps: a container removed before it was read to the end, the collector not running, a Docker log damaged, for example by a power cut, or a line the database refused to store.
- **A feed for other services.** `/v1/log-feed` hands every stored line to a consuming service once, in the order lines were saved, and says when lines it hadn't read yet were deleted by retention first.
- **Read-only, with one token per consumer.** The API only reads, and each program that uses it has its own bearer token and scopes.

[blackboxlog](https://github.com/lsariol/blackboxlog) is a Go package for logs Blackbox reads well. Using it is optional: every container is collected either way.

Blackbox is for diagnostic logs. It isn't a place for records that must not be lost: those belong in an application's own database.

### How it works

One Go binary runs as three containers:

| Container | What it does |
|---|---|
| `blackbox-proxy` | The only part with the Docker socket. It has no network: it lists containers and passes their log bytes through a Unix socket without reading them. |
| `blackbox-collector` | Follows every container's log through the proxy, parses and redacts each line, saves it to Postgres, and applies the database migrations. |
| `blackbox-api` | Serves searches, error counts and collection status to authenticated consumers on port 3190, and runs the CLI. |

A line counts as read once its transaction commits, together with its container's checkpoint. There's no retry queue: after any failure, the collector reads again from Docker's log files.

| Event | Result |
|---|---|
| Collector restart, database or proxy outage | It resumes from the checkpoints: nothing is lost and nothing is stored twice. |
| A container removed before it was read to the end | A `container_removed` gap. |
| The collector down for over a minute | A `collector_down` gap. |
| A damaged Docker log | Docker silently skips what's after the damage, so Blackbox checks for that, records a `log_damaged` gap and keeps collecting new lines. |
| Postgres refuses a line's fields | That line is stored without them and marked `attrs_dropped`; the other lines keep theirs. |
| Postgres refuses a line even without its fields | That line isn't stored. A `record_refused` gap with its container and time is saved in the same transaction as the rest of its batch, `status` counts it, the collector warns at most once a minute, and collection goes on. If Postgres refuses every line, or the cause is a connection, permission or schema problem, nothing is left out: the batch is read again once the database accepts it. |

### The CLI

The CLI runs in the `blackbox-api` container, either as a shell or one command at a time:

```bash
docker exec -it blackbox-api /blackbox shell
docker exec blackbox-api /blackbox search --level error --since 6h
```

| Command | What it shows |
|---|---|
| `search [text] [flags]` | Lines by time, project, service, container, version, level, stream, text or field |
| `show <id>` | One line with every field |
| `context <id>` | The lines around a line |
| `errors` | Repeated errors, grouped, most frequent first |
| `status` | Collection health; it exits non-zero when something needs attention |
| `sources` | Every project and service with logs |
| `gaps` | Known and possible loss |
| `consumers`, `migrate status`, `version`, `help`, `exit` | Setup |

`help <command>` shows each command's flags and examples.

### The API

`blackbox-api` listens on port 3190 and isn't published: other containers reach it on the same Docker network. Every `/v1/` request needs `Authorization: Bearer <token>`.

| Endpoint | Returns |
|---|---|
| `GET /healthz` | Whether the API and its database are up, without a token |
| `GET /v1/logs` | A search, newest or oldest first, a page at a time |
| `GET /v1/logs/{id}` | One line with its fields and where it came from |
| `GET /v1/logs/{id}/context` | The lines around a line in the same container |
| `GET /v1/log-feed` | Every line once, in the order lines were saved, a page at a time (below) |
| `GET /v1/sources` | The projects, services and versions with logs |
| `GET /v1/gaps` | Known and possible loss in a time range |
| `GET /v1/status` | Collection health |
| `GET /v1/migrations` | The database migrations and when each was applied |
| `GET /v1/stats/errors` | Error and warning lines per project, per hour or day |
| `GET /v1/stats/errors/groups` | Repeated lines grouped by fingerprint, most first |

Each consumer's token carries scopes. `logs:read` reads everything except the feed. `feed:read` reads the feed. `status:read` reads only `/v1/status` and `/v1/gaps`. A token without the scope an endpoint needs gets `403`.

### The log feed

`GET /v1/log-feed?cursor=<cursor>&limit=<n>` is for a service that processes every line Blackbox stores, such as an analytics job. It needs `feed:read`. Leave `cursor` out for the first request, which starts at the oldest line Blackbox still has. After that, pass the previous answer's `next_cursor` exactly as it came, and store it in the same transaction as what you did with the page. `limit` is 1 to 1,000, and 1,000 by default. A page also stops before its records pass 4 MiB of JSON, but always holds at least one record.

```json
{
  "records": [
    {
      "id": 41, "ts": "2026-12-01T09:30:00.123456Z", "project": "web", "service": "site",
      "container": "web-site", "image": "example/site:1.4.0", "version": "v1.4.0",
      "stream": "stdout", "level": "info", "message": "request handled",
      "attrs": { "ip": "192.0.2.10", "path": "/docs", "status": 200, "dur_ms": 12.5 },
      "truncated": false, "redacted": false, "attrs_dropped": false
    }
  ],
  "next_cursor": "ZjE6M2YwYzlhNTItN2QxZS00YjhhLTljMmYtNWU2ZDdhOGI5YzBkOjQz",
  "has_more": true,
  "coverage": {
    "state": "complete_within_retention",
    "epoch": "3f0c9a52-7d1e-4b8a-9c2f-5e6d7a8b9c0d",
    "retention_gap_possible": false,
    "oldest_available_ts": "2026-11-16T00:00:01Z"
  }
}
```

- **Records** have the same fields as a search's, plus `attrs_dropped`. That field is `true` when Postgres refused the line's fields, so the line was stored without them. Only the lines whose fields were refused lose them; the other lines saved with them keep theirs. Records come in the order they were saved, which isn't the order of `ts`: a container's backlog read late has older times than lines saved before it. Apply any cut-off by time yourself. Never use `ts` or `id` as your position: only the cursor.
- **`next_cursor`** is opaque. It's returned on every page, empty ones too. `has_more: true` means ask again at once. `false` means you've caught up, so poll again later with the same cursor.
- **Order.** Every insert waits its turn for a lock that the database takes before it hands out any id, and keeps it until the insert commits. So a line committed later never gets a lower position. A position skipped because its transaction rolled back is not a loss.
- **Coverage** describes the records between the cursor you sent and `next_cursor`. `complete_within_retention` means you got every line Blackbox saved in that stretch. `retention_gap_possible` means retention (30 days, 1 GB) deleted at least one line after your cursor before you read it. The page still brings every line that's left, and `retention_gap_possible` is `true`. A first read without a cursor also says this, since Blackbox can't vouch for what was deleted before you started. Lines Blackbox never received, and lines it received but couldn't store (`record_refused`), are listed by `GET /v1/gaps`, as for any consumer.
- **Errors.** `400` with `"code": "invalid_request"` for a bad `limit` or an unknown parameter, or `"invalid_cursor"` for a cursor the feed didn't give out. `409` with `"code": "epoch_mismatch"` means the feed started a new epoch, after its database was restored: start again without a cursor, and expect lines you've already processed to come again. `409` with `"code": "cursor_ahead"` means the database went back in time without a new epoch: keep your cursor and retry until the operator starts one. Both `409` answers carry the current `epoch`. `503` with `"code": "restore_pending"` and a `Retry-After` header means the database was just restored from a backup and the feed hasn't started its new epoch yet. It answers every request this way, with or without a cursor, until the collector saves its next line, usually within seconds. Keep your cursor and retry: you'll then get `epoch_mismatch`.

Example answers for each case are in [`internal/api/testdata/feed/v1/`](internal/api/testdata/feed/v1/), checked by the tests. The cursor's `f1` prefix and the path's `/v1/` are the contract's version.

## Requirements

- Go 1.27.5
- Docker, to run the containers and the test stage
- PostgreSQL 16. Blackbox's roles (`blackbox_owner`, `blackbox_app` and `blackbox_reader`) must be able to run `pg_catalog.pg_control_system()`, which every role can by default. If an administrator revoked it, the feed's migration stops Blackbox before changing anything and names the fix: as a superuser, in Blackbox's database, `GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO blackbox_owner, blackbox_app, blackbox_reader;`.

## Getting started

1. Create the Docker network the containers join, if it doesn't exist: `docker network create spark`.
2. Create the database and its roles: run `scripts/db/setup.sql` with `psql` as a superuser, giving a password for each login role. It's safe to run again, and never changes the password of a role that exists.

   ```bash
   psql -U postgres -d postgres -v migrator_password=... -v app_password=... -v reader_password=... -f scripts/db/setup.sql
   ```

3. Copy `.env.example` to `.env` and fill it in: the three connection strings, as the containers reach Postgres, and a token of at least 32 random characters for each API consumer (`openssl rand -hex 32`).
4. Start it:

   ```bash
   docker compose -f docker-compose.yml -f docker-compose.dev.yml up --build
   ```

All three containers turn `healthy` in `docker ps`, and `docker exec blackbox-api /blackbox status` prints no "Needs attention" line. The development compose file publishes the API on `127.0.0.1:3191`.

## Configuration

Everything is read from the environment.

| Variable | Default | Meaning |
|---|---|---|
| `APP_ENV` | `prod` | `prod`, or `dev` for readable logs and a `(dev)` prompt |
| `BLACKBOX_VERSION` | `dev-<commit>` | The version it reports |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |
| `TZ` | `UTC` | The time zone the CLI shows times in |
| `BLACKBOX_DATABASE_URL` | | The collector's connection string, as `blackbox_app` |
| `BLACKBOX_DATABASE_MIGRATOR_URL` | | The connection string that runs migrations, as `blackbox_migrator` |
| `BLACKBOX_DATABASE_READER_URL` | | The API's connection string, as `blackbox_reader` |
| `BLACKBOX_CLI_TOKEN` | | The CLI's API token, at least 32 characters |
| `SHARED_BLACKBOX_VISTA_TOKEN` | | Vista's API token, at least 32 characters |
| `SHARED_BLACKBOX_WAKE_TOKEN` | | Optional: Wake's token for the log feed, at least 32 characters. Without it, the `wake` consumer is off |

The API doesn't start without each required consumer's token, nor with a token shorter than 32 characters or one shared by two consumers. Consumers are defined in `internal/api/consumers.go`.

## Development

```bash
go test ./...                                              # the tests
docker build --target test .                               # gofmt, vet and the tests with -race, as before a deploy
scripts/test-db.sh up && eval "$(scripts/test-db.sh env)"  # a throwaway Postgres, so the database tests run too
scripts/test-db.sh down                                    # remove it
```

In Git Bash on Windows, set `MSYS_NO_PATHCONV=1` first, or `docker exec … /blackbox` has its path rewritten.

## Deployment

`docker-compose.yml` is written for [Lighthouse](https://github.com/lsariol/lighthouse), which deploys each version tag. It expects an external Docker network named `spark` and reads its secrets from the environment. `blackbox-proxy` mounts the Docker socket and runs as root to read it; the other two containers run as user 10001. Changes are listed in [CHANGELOG.md](CHANGELOG.md).

**Every restore of the database from a backup ends with a new feed epoch.** Positions handed out before the restore point at different lines afterwards, since the restored database hands their ids out again. Before starting the collector, run this in `psql` as `blackbox_migrator`:

```sql
SELECT blackbox.rotate_feed_epoch();
```

Blackbox also notices a restored dump by itself. The feed's state records the server and database it was written in, so after a restore into a new server or a new database the feed answers `restore_pending`, and the collector's next save starts a new epoch. It can't notice a copy of Postgres's data folder put back in place, so the step above is still required. Restarting Postgres or Blackbox never starts a new epoch.

Do the same after anything else that bypasses the database's triggers on `blackbox.records`: disabling them, loading rows with `session_replication_role = replica`, or resetting its id sequence. Running an older Blackbox version on the new schema needs nothing, because the database's triggers keep the feed's order for it too.

## License

See [LICENSE](LICENSE).
