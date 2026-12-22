# Changelog

All notable changes to Blackbox. Versions follow [semantic versioning](https://semver.org).

## v0.0.5 (2026-12-22)

Blackbox's containers now say that they're infrastructure.

### Changed
- **Every service has the label `com.mobasity.group: infrastructure`**, so a monitor that reads it, such as Sonar, counts a Blackbox container that's down as a problem with the server itself, not with one app. Collection, the API and the CLI are unchanged, and there's no migration or new setting.

## v0.0.4 (2026-12-16)

The log feed's first consumer, Wake, is now called Tide.

### Breaking
- **The feed's consumer is `tide`**, with its token in `SHARED_BLACKBOX_TIDE_TOKEN` instead of `SHARED_BLACKBOX_WAKE_TOKEN`. Its scopes, `feed:read` and `status:read`, and the feed itself are unchanged. A deployment that fills variables from a secret store needs the new key to exist, and no longer needs the old one.

## v0.0.3 (2026-12-16)

The log feed: every stored line once, in the order it was saved, for services that process all of Blackbox's lines, with Wake as its first consumer. Collection also keeps going past lines Postgres can't store.

### Added
- **`GET /v1/log-feed`** returns every stored line once, in the order it was saved, with an opaque cursor, `has_more`, and a `coverage` object that says whether retention deleted lines before they were read. A page holds up to 1,000 lines and 4 MiB. Example answers for every case are in `internal/api/testdata/feed/v1/`.
- **Feed epochs.** A cursor from before a database restore is refused with `409 epoch_mismatch` and one ahead of the database with `409 cursor_ahead`. A database restored from a dump answers `503 restore_pending` until its next saved line starts a new epoch. `SELECT blackbox.rotate_feed_epoch();` starts one by hand, and every restore ends with it.
- **Scopes.** Each consumer's token carries scopes: `logs:read` for everything except the feed, `feed:read` for the feed, and `status:read` for `/v1/status` and `/v1/gaps` only.
- **Wake can read the feed**, with its own token in `SHARED_BLACKBOX_WAKE_TOKEN` and the scopes `feed:read` and `status:read`. The API also starts without it, with that consumer off.
- **`record_refused` gaps.** A line Postgres refuses to store even without its fields is left out and recorded as a gap with its container and time, and collection goes on.
- **Feed records carry `attrs_dropped`**, true for a line stored without the fields Postgres refused. `/v1/status` reports `attrs_dropped_24h`, `records_refused_24h` and the feed's epoch, and the CLI's `status` shows them.

### Changed
- **Migration 00003** adds the feed's state and triggers on `blackbox.records` that keep saves in id order and record deletions, so v0.0.2 also runs correctly on the new schema. It needs Blackbox's roles to be able to run `pg_catalog.pg_control_system()`, as every role can by default; if they can't, it stops before changing anything and its error names the grant.
- The compose file passes `SHARED_BLACKBOX_WAKE_TOKEN` to `blackbox-api`, so a deployment that fills variables from a secret store needs the key to exist.
- Go 1.27.5, which fixes several standard-library vulnerabilities, and blackboxlog v0.1.1.

### Fixed
- **A batch Postgres refuses because of one line's fields** now keeps every other line's fields. Before, every line in the batch was stored without its fields.
- **A line Postgres refuses even without its fields no longer stops collection.** Before, the collector retried its batch forever and saved nothing after it.

## v0.0.2 (2026-11-18)

Error counts and repeated errors, for the CLI and for Vista, Spark's dashboard, which becomes the API's second consumer.

### Added
- **Vista can use the API**, with its own token in `SHARED_BLACKBOX_VISTA_TOKEN` and the same read access as the CLI.
- **`GET /v1/stats/errors`** counts error and warning lines per project, per hour or day, with each project's totals.
- **`GET /v1/stats/errors/groups`** groups repeated lines by project, service, level and fingerprint: the message and its `err` field, with ids and numbers taken out. Each group has a count, when it was first and last seen, and its newest line, for `context`. Both endpoints cover the last 24 hours unless given a range, and at most 31 days.
- **The CLI's `errors` command** lists the repeated errors, most frequent first; `--level warn` adds warnings.
- An MIT `LICENSE`.

### Changed
- **`blackbox-api` needs a token for every consumer to start**, now including `SHARED_BLACKBOX_VISTA_TOKEN`.
- The image runs as user 10001; only `blackbox-proxy` runs as root, set in the compose file, to read the Docker socket.
- Blackbox's start line no longer repeats its version and environment, which are read from Docker.
- Go 1.27.4.
- The README is rewritten, with the features, the API and every setting.

### Fixed
- **A service that stops on an error logs why at `ERROR`**, instead of as plain text with no level, so searches and error counts include it.
- A shutdown that runs past its time limit is logged instead of ignored.

## v0.0.1 (2026-11-02)

Small fixes from Blackbox's first day collecting real logs.

### Changed
- **The API moved to port 3190** (`blackbox-api:3190` on `spark`), and to 3191 for local development. It stays unpublished in prod.

### Fixed
- **Ordinary sentences about cookies are no longer hidden:** chat lines such as "Your daily cookie: …" were redacted as if they were `Cookie:` headers. Real cookie headers and `cookie=` values still are.
- **Tabs in log lines show as spaces in the CLI**, not `?`. Multi-line Postgres statements are readable now.

## v0.0.0 (2026-11-02)

First version: every container's logs, collected, kept for 30 days and searchable from the CLI.

### Added

- `blackbox-proxy`: the only part with the Docker socket. It has no network, lists containers without their environment or mounts, and passes log bytes through without reading them.
- `blackbox-collector`: follows every container, running or stopped, unless it's labelled `com.mobasity.logs=off`. Each line's project, service and version come from Docker's labels.
- Lines are parsed from JSON, `slog` text, Go's `log`, cloudflared and Postgres. Anything else is kept as plain text with level `unknown`.
- Secrets in lines are hidden: bearer tokens, passwords in URLs, `Authorization` and `Cookie` values, and values under sensitive names.
- Each batch of lines is saved in one transaction with its containers' checkpoints, so a restart or an outage loses nothing and repeats nothing.
- Known and possible loss is recorded as a gap: a container removed before it was read, the collector being down, or a Docker log damaged by a power cut.
- Retention of 30 days, with a 1 GB cap that removes the oldest records first.
- `blackbox-api`: authenticated search, single records, surrounding lines, sources, gaps and status, on `blackbox-api:2600`.
- The CLI: `search`, `show`, `context`, `status`, `sources`, `gaps`, `consumers`, `migrate status`, `version`, `help`.
- Blackbox's own logs follow Spark's logging standard, through `blackboxlog`.
