# Changelog

## Unreleased

### Removed

- **Breaking:** the gRPC server, its `orisun-pg` and `orisun-sqlite` binaries, its
  Docker images, the protobuf definitions, and the Go, Node.js, and Java clients.
  Orisun now runs inside your application: use `embedded/postgres` or
  `embedded/sqlite` in Go, or `@orisun/embedded` in Node.js.
  Applications that need the server or a client stay on `0.18.0`.
- **Breaking:** `ORISUN_NATS_PORT` and `NatsConfig.Port`. The embedded NATS server no
  longer opens a client port for other processes.
- **Breaking:** `InitializeNATS` and `InitializeEventStore`.

### Added

- `@orisun/embedded`, a Node.js package that runs the store in the application's
  process, and the C library behind it.
- `EnableOpenTelemetryMetrics` on embedded stores.

### Changed

- **Breaking:** clustering embedded NATS requires `ORISUN_NATS_CLUSTER_PASSWORD`, the
  same on every node. Earlier releases ignored the cluster username and password and
  accepted any node.
- **Breaking:** embedded saves reject an empty batch, an event without a type, and
  metadata that is not a JSON object. These and malformed data return
  `CodeInvalidArgument`.
- **Breaking:** only one store can use a SQLite directory at a time. `Start` returns
  `CodeFailedPrecondition` for a second one.
- `Close` on a SQLite store returns once its files are released.
- The embedded NATS server writes to the store's logger instead of standard error.

### Fixed

- `Start` returns an error when PostgreSQL is unreachable, a migration fails, or a
  NATS cluster port or route is unusable. These ended the host process.
- The embedded NATS server no longer exits the host process on `SIGINT` or `SIGTERM`
  before the application can close the store.
- Each logger keeps its own level. Every logger in a process used the level of the first.
- PostgreSQL connection settings may contain spaces, quotes, and backslashes. Such a
  password failed to connect, and the error repeated part of it.
- Nodes that start together on an empty PostgreSQL database no longer collide while
  creating the schema.

## 0.18.0 - 2026-12-31

### Removed

- **Breaking:** users, roles, credentials, and sessions. The server no longer
  authenticates or authorizes requests; restrict access with the network or mutual
  TLS. It refuses to start while `ORISUN_ADMIN_USERNAME`, `ORISUN_ADMIN_PASSWORD`,
  or `ORISUN_AUTH_SESSION_TTL` is set.
- **Breaking:** the `CreateUser`, `DeleteUser`, `ChangePassword`,
  `SetUserBoundaryPermissions`, `ListUsers`, `ValidateCredentials`, and
  `GetUserCount` Admin RPCs. Existing user events and tables are left in place.

### Fixed

- `GetEventCount` counts every event exactly once. On SQLite a new boundary's count
  was usually one too high, and on both backends a restart between storing the count
  and its checkpoint counted an event twice. Both now move in one transaction. SQLite
  metadata databases upgrade to version `3`, which discards stored counts so they
  are recomputed from the event log. Earlier releases cannot open them afterwards.

## 0.17.1 - 2026-12-27

### Fixed

- SQLite: a `GetLatestByCriteria` call canceled while running no longer returns its
  connection to the pool with the transaction still open. Later requests on that
  connection failed with `cannot start a transaction within a transaction`, or read
  an old snapshot, until restart. In memory mode, saves failed too.

## 0.17.0 - 2026-12-24

### Changed

- PostgreSQL compiles CCC consistency queries in each caller before queueing,
  instead of inside the serialized write function.
- PostgreSQL installs a write function per boundary,
  `<boundary>_orisun_write_events`, with its tables bound as constants, so the
  bulk insert's plan is cached per session instead of being parsed and planned
  on every flush while the writer lock is held. Boundary initialization
  reinstalls it on every startup; startup drops the shared
  `insert_event_requests_v2` and `insert_event_requests_v3` functions.
  `orisun_event_document`, which builds in-flush CCC candidate documents, is
  now declared `STABLE` so PostgreSQL inlines it instead of planning its body
  for every request.
- PostgreSQL stores the event envelope in typed columns and keeps only
  application fields in `data`, removing the second copy of metadata from every
  row. Criteria, index definitions, and reads on reserved `__*` fields are
  unchanged. Startup upgrades schema versions 4 and 5 to version 6 by copying
  each boundary's event table; see the storage upgrade policy for disk, lock,
  and rollback requirements. The copy discards the legacy `__eventId` key that
  events written before 0.16.0 still carry, and refuses to start while a
  managed index reads `__eventId`. The rewritten table no longer has the
  `idx_global_order_covering` index, which duplicated the key of
  the position index, or a foreign key to the write table;
  both only added work to every insert.
- PostgreSQL no longer stores `pg_xact_id` or filters ascending reads by it.
  Positions are drawn under a per-boundary lock held until commit, which
  already makes every read a stable committed prefix. Long-running transactions
  elsewhere in the database cluster no longer delay subscriptions. The version
  6 upgrade drops the column.
- PostgreSQL orders reads and indexes by `global_id` alone, which is position
  order. The version 6 upgrade removes `idx_event_order_visibility_covering` in
  favour of the primary key, and rebuilds the event-type and managed indexes
  without `transaction_id`. Unmanaged indexes ending in
  `transaction_id, global_id` should be recreated ending in `global_id DESC`.
  The upgrade refuses to start if stored events are out of position order.
- PostgreSQL allocates `global_id` after the highest position in the event and
  write tables, under the boundary lock, and drops the per-boundary sequence, so
  rolled-back flushes no longer leave gaps and a restored sequence can no longer
  disagree with its table. The version 6 upgrade carries the sequence's value
  forward so no issued position is reused.
- PostgreSQL no longer uses `LISTEN/NOTIFY`. `pg_notify` takes a server-wide
  lock through commit, so busy boundaries queued behind each other despite
  their separate writer locks. Each node now publishes a NATS hint for its own
  commits, for both backends, and relays no longer hold a boundary lease. A node
  that stops between commit and hint delays delivery until the subscription
  idle threshold; no events are lost. Processes that share a database must also
  share NATS to wake each other promptly.
- **Breaking:** removed `ORISUN_PG_LISTEN_ENABLED`, which is now ignored, and
  the Go APIs behind it: `config.PostgresDBConfig.ListenEnabled`,
  `postgres.PGNotifyListener`, `DatabaseRuntime.Listener` (use
  `SignalProvider`), and `server.Backend.Start`/`Close`.
  `sqlite.SqliteEventNotifier` is now `orisun.CommitNotifier`, and
  `orisun.StartNotificationRelays` no longer takes a lock provider.
- SQLite orders reads and indexes by `global_id` alone. It is the rowid, which
  every index entry already ends in, so the position index is gone and the
  event-type and managed indexes store only their own fields. Storage upgrades
  automatically from event versions 6 to 10 to version 11; versions 9 and 10
  rebuild indexes without copying events. Unmanaged indexes ending in
  `transaction_id, global_id` should be recreated without those columns. The
  upgrade refuses to start if stored events are out of position order. Earlier
  binaries reject version 11.
- SQLite allocates positions after the highest one in the event and write tables,
  so removing event rows by hand no longer frees their positions.
- PostgreSQL saves with many events now take time proportional to their size. The
  write function re-read the whole request for every event, so an 8,000-event
  save held the boundary's writer lock for seconds, and larger ones could exceed
  the flush timeout.
- Query tags with invalid UTF-8 are rejected with `INVALID_ARGUMENT`. They could
  never match stored JSON. gRPC clients already could not send them.
- PostgreSQL now rejects direct prepared saves whose data sets reserved root
  fields, matching API ingress and SQLite. They were previously overwritten
  silently.
- Server builds, container images, and CI use Go 1.27.5, which fixes standard
  library vulnerabilities in 1.27.4. Source builds require Go 1.27.5 or newer.

## 0.16.0 - 2026-12-16

### Breaking Changes

- Removed `event_id` from `EventToSave` and `Event`; proto field 1 and the
  name are reserved, and the server ignores field 1 from older clients. The
  store never enforced or deduplicated it. An event is identified by its
  position, a save by `write_id`, and domain identifiers belong in event data.
  `__eventId` is no longer an envelope key for criteria or indexes.
- SQLite event storage upgrades automatically from event version 9 to 10 by
  dropping the `event_id` column. The upgrade refuses to start while any index
  reads `__eventId`; drop such indexes with the previous binary first. Earlier
  binaries reject version 10.
- PostgreSQL replaces `get_matching_events_v4` and `get_latest_by_criteria_v2`
  with `get_matching_events_v5` and `get_latest_by_criteria_v3`, and new writes
  no longer store `__eventId`. Events written earlier keep a legacy
  `__eventId` key in stored data that reads strip. Upgrade every node together;
  older nodes cannot read through the new functions.

## 0.15.0 - 2026-12-09

### Breaking Changes

- SQLite event storage upgrades automatically from event versions 6, 7, and 8
  to version 9 at startup by rewriting every event and rebuilding every index.
  Plan for upgrade time proportional to boundary size and free disk space of
  about 2.5 times the event database. Earlier binaries reject version 9, so
  rollback requires restoring the pre-upgrade backup. See the storage upgrade
  policy for the full procedure.

### Changed

- SQLite stores the event envelope in typed columns and keeps only application
  fields in `data`, clustering the log by `global_id` and dropping the separate
  position counter table. Criteria, CCC checks, index definitions, and live
  filters on reserved `__*` fields select the same events. The upgrade sorts
  index rebuilds on disk, overriding `temp_store` while it runs, so its memory
  use does not grow with boundary size.
- SQLite now rejects direct prepared saves whose data sets reserved root fields,
  matching API ingress. They were previously overwritten silently.
- Server builds, container images, and CI use Go 1.27.4. Source builds require
  Go 1.27.4 or newer.
- Updated dependencies, including `nats.go` 1.56.0, OpenTelemetry 1.48.0,
  `golang.org/x/crypto` 0.60.0, and `modernc.org/sqlite` 1.64.0.

## 0.14.3 - 2026-11-07

### Changed

- PostgreSQL and SQLite group commit share one coordinator for bounded
  admission, batching, cancellation, flush timeouts, completion, and shutdown.
  Caller cancellation cannot control a shared transaction, and results reach
  callers only after commit.
- Requests are prepared before writer ownership: PostgreSQL before taking the
  advisory lock, SQLite before the writer transaction. CCC semantics are
  unchanged.
- Updated dependencies, including `nats.go` 1.55.0, `golang.org/x/crypto`
  0.58.0, `golang.org/x/net` 0.61.0, and `modernc.org/sqlite` 1.61.0.

## 0.14.2 - 2026-10-21

### Changed

- Server builds, release binaries, Docker images, and CI use Go 1.27.3. Source
  builds require Go 1.27.3 or newer.

## 0.14.1 - 2026-10-13

### Fixed

- SQLite's built-in event-type index uses the same scalar JSON expression as
  content-query reads and CCC checks, so event-type lookups use the index
  instead of sorting through a temporary B-tree. SQLite event versions 6 and 7
  upgrade to version 8 at startup by rebuilding only that index.

## 0.14.0 - 2026-10-10

### Breaking Changes

- Removed the FoundationDB backend, including its configuration, binary,
  embedding package, Docker flavor, and build scripts. Existing FoundationDB
  deployments must migrate to PostgreSQL or SQLite; there is no cross-backend
  conversion.
- `SaveEventsV2` is the sole server write RPC. Applications calling the legacy
  `SaveEvents` RPC must upgrade to an updated client or call `SaveEventsV2`.
  Updated Go, Node, and Java clients retain their single-query `SaveEvents`
  methods and translate them to the canonical RPC.
- Embedded Go appends carry `Consistency` observations, each pairing a
  complete content query with its observed position. The `ExpectedPosition` and
  `Subset` append fields and the legacy full-event publisher APIs are removed.
  Custom lock providers implement the explicit `AcquireLock` lease lifecycle.
- Removed `ORISUN_POLLING_PUBLISHER_BATCH_SIZE`,
  `ORISUN_NATS_EVENT_STREAM_MAX_BYTES`, `ORISUN_NATS_EVENT_STREAM_MAX_MSGS`, and
  `ORISUN_NATS_EVENT_STREAM_MAX_AGE`.
- Startup upgrades only the v0.13.0 storage formats (PostgreSQL schema version
  4, SQLite event version 6 and metadata version 1). Older or unversioned stores
  require export and import into a fresh store.

### Added

- Content-query tags support `eq`, `ne`, `gt`, `gte`, `lt`, and `lte`. Ordered
  comparisons use the stored JSON type: numbers compare exactly and strings in
  UTF-8 byte order. Missing and null fields never match.

### Changed

- Subscriptions read every delivered event from the durable backend. Core NATS
  carries empty boundary wake-up hints; JetStream continues to serve leases and
  admin messaging. Subscription cursors advance only after successful handler
  delivery, and a subscription without `after_position` delivers the latest
  matching event, then continues forward.
- An idle watchdog publishes a boundary hint after
  `ORISUN_SUBSCRIPTION_IDLE_THRESHOLD` of silence (default `10s`).
- PostgreSQL upgrades to schema version 5 and SQLite to event version 7 and
  metadata version 2, removing obsolete publisher checkpoint tables.
- Go builds use Go 1.27.2.

## 0.13.0 - 2026-09-27

### Changed

- PostgreSQL and SQLite each use one group-commit save path with optimized CCC
  checks. PostgreSQL groups criteria by shape, and managed indexes include
  descending position columns so latest-context lookups filter and order
  through one index.
- SQLite content-query equality no longer depends on an index's declared value
  type. Managed index definitions are checked against their physical
  definitions on both backends, and reusing an index name with a different
  definition returns `ALREADY_EXISTS`.
- PostgreSQL schema version 4 rebuilds older API-managed indexes at boundary
  initialization under an exclusive table lock. SQLite rebuilds older managed
  index definitions at startup. Rollback requires restoring the pre-upgrade
  backup.

## 0.12.0 - 2026-09-23

### Breaking Changes

- Event-type criteria, subscription filters, and index declarations use
  `__eventType` instead of `eventType`. The API `event_type` field and SDK
  `eventType` property are unchanged.
- Top-level `__*` application-data fields are reserved. New writes reject them,
  and retrieval removes them from returned application data.
- Storage migrates at startup to a backend-owned event envelope. Stop every
  process, back up the deployment, and start one upgraded process with traffic
  paused. Rollback requires restoring the pre-upgrade backup. Deployments older
  than 0.8.0 must first perform the documented bridge upgrade.

### Added

- Accepted writes persist their consistency context atomically with their
  events. Events and write results expose a write ID, and `GetWriteContext`
  retrieves the retained context.
- Go, Node.js, and Java clients support `GetWriteContext`. Node.js positions
  accept `number | string` for exact 64-bit values.

### Changed

- Go builds use Go 1.27.1. gRPC is pinned to a revision containing the fix for
  GO-2026-6443.

## 0.11.1 - 2026-09-16

### Added

- Opt-in in-memory SQLite storage with `ORISUN_SQLITE_IN_MEMORY=true`, or
  `cfg.Sqlite.InMemory = true` when embedding. State lasts for the store's
  lifetime, and each embedded store has isolated databases. File-backed SQLite
  remains the default.

## 0.11.0 - 2026-09-05

### Added

- Added `SaveEventsV2`, which atomically validates multiple query-level CCC
  observations before appending. Each observation binds one complete OR query
  to its latest matching position.

### Deprecated

- The single-query `SaveEvents` shape. Existing clients remain wire-compatible
  through the server's translation to `SaveEventsV2`.

## 0.10.0 - 2026-07-30

### Breaking Changes

- Removed YugabyteDB support and the `ORISUN_PG_DIALECT` configuration. The
  PostgreSQL backend now targets PostgreSQL only. YugabyteDB deployments must
  migrate to PostgreSQL, SQLite, or FoundationDB before upgrading to 0.10.0;
  Orisun does not perform an in-place cross-backend migration.
- Removed `PostgresDBConfig.Dialect` and `RunDbScriptsWithDialect`; the
  `NewPostgresBoundaryProvisioner` constructor no longer accepts a dialect.

### Added

- Added a compiled end-to-end gRPC benchmark runner with configurable
  workloads, concurrency sweeps, warm-up and measurement windows, mixed
  reader/writer scenarios, reproducible server and runner build metadata, and
  incremental JSON and CSV reports. `task benchmark` and
  `collect_benchmarks.sh` expose the runner without using `go run`.
- Published reproducible PostgreSQL, SQLite, and FoundationDB
  benchmark results with raw CSV downloads and interactive throughput and p99
  latency charts. The benchmark runner rejects development builds so published
  results remain tied to identifiable server and runner artifacts.

### Changed

- PostgreSQL group commit now resolves canonical CCC batches set-wise while
  preserving request-order semantics inside each transaction. It supports
  duplicate contexts, mixed indexed key shapes, multi-tag AND criteria,
  multi-criterion OR queries, query-less events that affect later checks, and
  multi-event saves with consecutive global IDs.
- PostgreSQL now uses specialized bulk paths for independent single-tag CCC
  contexts and multi-event unconditional saves. Requests with validation
  behavior that requires isolation continue through the ordered savepoint path.
- Increased the default PostgreSQL group-commit request limit from 256 to 512.
  Operators can still tune the request limit, event limit, queue capacity, and
  optional coalescing delay for their workload.

## 0.9.4 - 2026-07-25

### Fixed

- PostgreSQL startup now runs the current boundary schema initializer before
  registering each catalog-loaded boundary. Upgrades from older releases
  therefore create newly introduced boundary tables before APIs become
  available.

## 0.9.3 - 2026-07-25

### Fixed

- PostgreSQL and YugabyteDB ordering indexes no longer include unbounded event
  `data` or `metadata`. Existing payload-bearing Orisun-managed indexes are
  detected and replaced during boundary initialization, preventing valid event
  writes from failing when a B-tree entry exceeds PostgreSQL's tuple-size limit.
- PostgreSQL concurrent index creation now verifies `pg_index.indisvalid`
  before reporting `READY`. Failed builds and retries automatically remove
  invalid physical indexes while leaving metadata `BUILDING` for a clean retry.

### Changed

- Admin RPCs now enforce the existing role model. Boundary and user
  administration require `ADMIN`; boundary inventory and event counts allow
  `ADMIN` or `OPERATIONS`; password changes remain authenticated self-service.
- `CreateUser` now rejects unsupported or incorrectly cased role values instead
  of storing roles that can never satisfy authorization checks.
- Session tokens now have a configurable sliding inactivity timeout through
  `ORISUN_AUTH_SESSION_TTL`, defaulting to `24h`, with at most 16 live sessions
  retained per user.
- Password changes and user deletion now revoke the affected user's active
  sessions. Authentication debug logs no longer include raw session tokens.
- `Admin/ValidateCredentials` now verifies credentials without creating and
  discarding an unreachable session token.
- The server now exposes unauthenticated standard gRPC health for the overall
  node, EventStore, and Admin services, with startup and context-cancellation
  readiness transitions. Readiness continuously probes JetStream and durable
  admin storage, becomes `NOT_SERVING` on dependency failure, and recovers
  automatically.
- `EventStore/GetServerInfo` now reports build metadata, storage backend,
  per-process node identity, and typed server capabilities. Official Go, Node,
  and Java clients expose the call.
- `EventStore/ListIndexes` and `EventStore/GetIndex` now report Orisun-managed
  index definitions and `BUILDING` or `READY` state across all storage
  backends. Official Go, Node, and Java clients expose both calls.
- OpenTelemetry now exports gRPC request counts, active calls, duration
  histograms, and canonical status codes over OTLP alongside traces. Prometheus
  integration remains collector-owned rather than adding an application scrape
  endpoint.
- OpenTelemetry now reports successful event-store commits, events, normalized
  payload bytes, durable commit-attempt latency, and CCC conflicts by boundary
  and bounded criterion shape without exporting criterion values or raw error
  messages.

### Release Notes

- PostgreSQL and YugabyteDB installations automatically rebuild the two legacy
  payload-bearing ordering indexes for each active catalog boundary on first
  startup. No manual repair SQL is required. Startup can take longer while large
  indexes are rebuilt.
- This release carries forward the 0.9.0 breaking changes and migration
  requirements documented below.

## 0.9.2 - 2026-07-25

### Fixed

- Admin database operations now propagate request contexts through PostgreSQL,
  SQLite, and FoundationDB so cancellation and deadlines are honored.
- SQLite event reads now reject invalid stored `date_created` values instead of
  silently replacing them with the current time.
- PostgreSQL admin count columns now use `BIGINT` values instead of
  `VARCHAR(255)`, avoiding string conversions in projections and queries.

### Changed

- SQLite schemas now use ordered, atomic `PRAGMA user_version` migrations.
  Existing unversioned databases are adopted through the idempotent baseline,
  while databases created by a newer Orisun version are rejected.
- PostgreSQL startup automatically converts legacy admin count columns from
  `VARCHAR(255)` to `BIGINT`.
- Documentation is now versioned per release. The latest release remains at
  `/docs`, while in-progress documentation is available at `/docs/next`.

### Release Notes

- This release carries forward the 0.9.0 breaking changes and migration
  requirements documented below. Deployments older than 0.8.0 must upgrade
  through 0.8.0 and verify the boundary catalog before upgrading to 0.9.2.

## 0.9.1 - 2026-07-24

### Fixed

- Stabilized the YugabyteDB LISTEN/NOTIFY integration test by retrying only
  Yugabyte's transient SQLSTATE `55000` response while its notification
  internals finish initializing. Other listener errors still fail immediately.

### Changed

- Release publication now verifies successful CI for the exact tagged `main`
  commit instead of running the full test suite a second time. Manual release
  reruns also build from the resolved tag commit.
- Updated GitHub Release publishing to the Node 24-compatible
  `softprops/action-gh-release` v3 action.

### Release Notes

- This release carries forward all 0.9.0 breaking changes, behavior changes,
  and migration notes below.

## 0.9.0 - 2026-07-24

### Breaking Changes

- Replaced `ORISUN_PG_SCHEMAS` with `ORISUN_PG_ADMIN_SCHEMA`. PostgreSQL now
  bootstraps only the admin boundary; application boundary placements are
  replayed exclusively from the event-backed catalog. Existing installations
  from 0.7.x or earlier must not skip 0.8.0, which imports the complete legacy
  mapping. Startup now rejects a pre-existing PostgreSQL admin store without
  that catalog migration.
- Removed the tuple-return backend initialization functions. Go callers must
  use `InitializePostgresDatabaseRuntime`, `InitializeSqliteDatabaseRuntime`,
  `InitializeSqliteDatabaseRuntimeWithLockProvider`, or
  `InitializeFoundationDBRuntime`.
- Removed `InitialBoundaries` and the startup boundary-list parameters from
  backend and EventStore runtime APIs. Startup bootstraps only the configured
  admin boundary; application boundaries start exclusively through catalog
  replay.

### Changed

- Removed post-0.8 legacy boundary reconciliation. Fresh installations
  bootstrap only the admin boundary; all application boundaries are installed
  by replaying the durable catalog.
- Removed bridge-only storage migrations for legacy event columns, PostgreSQL
  logical positions and checkpoints, and pre-0.8 SQLite metadata layouts.
  Current schema initialization and restore-safe position handling remain.
- Removed rolling-upgrade compatibility for pre-0.8 literal JetStream lock
  values. Current nodes accept only versioned, expiring lease records.

### Migration Notes

- Existing installations must run 0.8.0 and verify that every expected
  boundary is `ACTIVE` before upgrading to this release.
- After the 0.8.0 catalog is verified, replace the remaining PostgreSQL admin
  mapping with `ORISUN_PG_ADMIN_SCHEMA=<admin-schema>`.

## 0.8.0 - 2026-07-24

### Breaking Changes

- Removed `ORISUN_BOUNDARIES`. Application boundaries are now immutable,
  event-backed definitions in the admin catalog and can be created or imported
  while the server is running.
- Embedded `SubscribeToEvents` now accepts an `eventstore.SubscribeRequest`
  and a synchronous `eventstore.EventHandler`. Embedded callers no longer
  receive generated `Event` messages through `MessageHandler`.
- Generated Go protobuf messages and gRPC stubs now live together in
  `github.com/OrisunLabs/Orisun/orisun/grpcapi`. Server-module callers that
  used generated request, response, event, or client types from
  `github.com/OrisunLabs/Orisun/orisun` must update that import. The gRPC wire
  contract is unchanged.

### Added

- Added Admin `CreateBoundary`, `ListBoundaries`, and
  `GetBoundary` RPCs, including asynchronous `PROVISIONING`, `ACTIVE`, and
  `FAILED` lifecycle states.
- Added matching boundary-management methods to the PostgreSQL, SQLite, and
  FoundationDB Go embedding packages and the Node Admin client.
- Added per-process durable catalog replay and independent provisioning retries
  so every clustered node installs newly defined boundaries without a restart
  and one failed definition does not block later definitions.

### Changed

- Moved Docker Hub publishing and image documentation from `orexza/orisun` to the OrisunLabs-owned `orisunlabs/orisun` repository.
- PostgreSQL schema mappings and SQLite boundary files are reconciled through
  `BoundaryCreated` events marked `existedBeforeCatalog` during the first
  upgraded startup. FoundationDB is beta and does not perform legacy catalog
  migration. New definitions provision backend storage, runtime registries,
  publishers, and dynamic projectors from the same event flow.

### Migration Notes

- Follow the complete
  [0.7.0 to 0.8.0 upgrade guide](docs/docs/operations/upgrading-0.7-to-0.8.md)
  for preflight checks, backend-specific configuration, rolling-upgrade
  sequencing, verification, client changes, and rollback.
- Back up the durable store and admin boundary, remove
  `ORISUN_BOUNDARIES` from the 0.8.0 configuration, and start one upgraded node
  first. If a template is shared with 0.7.0 nodes, retain the setting until the
  last old node is drained.
- Keep all existing PostgreSQL `boundary:schema` mappings in
  `ORISUN_PG_SCHEMAS` during the first startup and any mixed-version rollout.
  SQLite deployments must keep their existing storage directory unchanged for
  discovery.
- Verify every expected entry from `Admin/ListBoundaries` is `ACTIVE` before
  moving traffic or starting the remaining cluster nodes. Inspect `last_error`
  for failed provisioning.
- Replace embedded `MessageHandler[orisun.Event]` subscriptions with an
  `eventstore.EventHandler` callback. Return an error from the callback to stop
  the subscription; use the callback context for cancellation.
- Update direct imports of server-module generated Go types from
  `orisun` to `orisun/grpcapi`. Embedded domain types remain in `orisun` and
  do not depend on generated messages.
## 0.6.1 - 2026-07-18

### Changed

- Updated the project, CI/release workflows, and FoundationDB development/test containers to Go 1.26.5.
- Updated the README and documentation examples for the `v0.6.0` module path, binaries, and versioned container images.

## 0.6.0 - 2026-07-18

### Breaking Changes

- The root Go module has moved from `github.com/oexza/Orisun` to `github.com/OrisunLabs/Orisun`. Go consumers must update module requirements and imports to the new path.

### Migration Notes

- Replace `github.com/oexza/Orisun` with `github.com/OrisunLabs/Orisun` in `go.mod` and Go imports, then run `go mod tidy`.
- Fetch the migrated module with `go get github.com/OrisunLabs/Orisun@v0.6.0`.
- The gRPC wire contract, stored event format, configuration, and runtime behavior are unchanged. Version `v0.5.0` remains available under the former module path for consumers that have not migrated.

### Changed

- Protobuf `go_package` metadata and regenerated Go descriptors now use the OrisunLabs module path.
- Internal imports, embedding examples, build linker paths, release builds, and admin API documentation now consistently use the canonical module identity.
- Go, Node, and Java client submodules now point to the migrated shared protobuf definitions; the standalone client package identities are unchanged.

## 0.5.0 - 2026-07-18

### Breaking Changes

- Backend extensions now implement `EventsSaver.SavePrepared` with a canonical `PreparedEventBatch` and `EventsRetriever.GetBatch` with a contiguous `ReadEventBatch`. Third-party storage backends must migrate from the previous `Save` and protobuf-shaped `Get` methods.
- Embedded Go callers now receive `ReadEventBatch` from `OrisunServer.GetEvents`. Read positions are exposed as scalar `CommitPosition` and `PreparePosition` fields, and `DateCreated` is a `time.Time`. The public gRPC/protobuf contract is unchanged.
- Embedded `OrisunServer.GetLatestByCriteria` callers now pass `LatestByCriteriaQuery` and receive `LatestByCriteriaBatch`. Matches are positionally aligned with the input criteria and expose a `Found` flag plus a packed `ReadEvent`.

### Changed

- Event input is normalized once at the API boundary before storage, eliminating repeated backend JSON decoding.
- Publisher, catch-up, and latest-by-criteria reads stay in packed representations. The publisher validates a complete advancing batch before publishing, uses an allocation-bounded JSON encoder, and persists one checkpoint after the whole batch is acknowledged.
- Read pages are bounded at 10,000 rows. The gRPC API rejects larger page requests, while backend drainers continue paging by position.

## 0.4.10 - 2026-07-13

### Added

- SQLite now uses a per-boundary group-commit write path for `SaveEvents`. Requests are queued per boundary, flushed in batches, and each request still runs its own CCC check and savepoint inside the shared transaction.
- SQLite group-commit coverage now exercises batching, overflow, cancellation, panic recovery, notifier behavior, clean shutdown, direct-mode parity, gap-free concurrent commits, and cross-flush expected-position conflicts.
- Release CI now includes FoundationDB Docker image coverage and backend-specific release artifacts.

### Fixed

- SQLite defaults to `ORISUN_SQLITE_SYNCHRONOUS=FULL` so acknowledged WAL commits are fsynced before success returns. `NORMAL` remains available as an explicit throughput opt-out.
- SQLite CCC concurrency tests now cover concurrent saves against the same content-query context and verify that exactly one writer wins while losing writers receive `ALREADY_EXISTS`.
- SQLite group-commit tests now wait for the current blocker flush to start instead of assuming the single-flush counter begins at zero. This removes the CI timing race in `TestGroupCommit_InBatchSameExpectedPositionOnlyOneWins`.
- FoundationDB release builds now use a Go binding revision compatible with the packaged FoundationDB 7.3 runtime and headers, avoiding the API-800/header mismatch seen in failed release artifact builds.

### Changed

- SQLite stores derived operational state in `{boundary}_metadata.db` files so publisher/projector/admin metadata does not contend with the event-log writer.
- Release validation timeouts were extended for Docker-backed integration suites.
- Public docs and landing pages now include FoundationDB beta in the supported backend list.

## 0.4.0 - 2026-06-11

### Added

- `EventStore/GetLatestByCriteria` RPC: returns the latest event per criterion assembled from one consistent server-side read snapshot, plus a `context_position` for use as the next `expected_position`. Closes the mixed-snapshot gap where a context assembled from independent `GetEvents` calls can miss an event that committed between them below the observed max position. Implemented for PostgreSQL (single-statement `UNION ALL` of `LIMIT 1` lookups) and SQLite (one deferred read transaction).
- General-ledger workload e2e test (`TestE2E_LedgerWorkload_*`) driving concurrent double-entry transfers with carried balances through the public gRPC API, auditing carried-balance consistency, no-overdraft, money conservation, and debit/credit pairing.
- FoundationDB storage backend (`ORISUN_BACKEND=foundationdb`, built with `-tags foundationdb`). Event positions come from FoundationDB commit versionstamps, so plain appends and commands on different aggregates commit in parallel without a per-boundary sequence counter on the write path. Criteria reads and consistency conditions both require a ready covering index and fail closed (`FAILED_PRECONDITION`) otherwise; conflict ranges are scoped to the matching index slice. System indexes covering Orisun's own admin queries are created on the admin boundary at startup.
- `ORISUN_FDB_TRANSACTION_TIMEOUT_MS` (default `10000`) and `ORISUN_FDB_TRANSACTION_RETRY_LIMIT` (default unlimited) bound FoundationDB transactions.
- `scripts/fdb_test_container.sh` runs the FoundationDB backend tests against a throwaway single-node Docker cluster.

### Fixed

- PostgreSQL positions are now assigned in commit order per boundary: `insert_events_with_consistency_v3` takes a per-boundary advisory lock from position draw until commit. Previously a concurrent batch could draw lower `global_id`s, stay in flight while a later-drawn batch committed, and then commit below a context max another writer had already observed. A scalar expected-position check could not detect that case. The lock closes that window; the cost is that writes within one boundary serialise from draw to commit (the SQLite and FoundationDB backends already had commit-ordered positions). The function is replaced automatically at startup; no data migration.

## 0.3.1 - 2026-06-06

### Fixed

- Preserved pre-`0.3.0` read and subscription cursor semantics for PostgreSQL-backed stores. Clients can continue using `{0, 0}` as the beginning cursor for `GetEvents` and `CatchUpSubscribeToEvents`.
- PostgreSQL logical `commit_position` values are now derived as `MAX(global_id) + 1` for each committed batch, so no event is emitted at the exact `{0, 0}` position while existing zero-based `prepare_position` values remain unchanged.
- PostgreSQL startup migration now remaps legacy publisher and projector checkpoints to the corrected logical commit positions without changing stored `global_id` / `prepare_position` values.

## 0.3.0 - 2026-06-06

### Breaking Changes

- PostgreSQL event positions no longer expose PostgreSQL internal transaction IDs as `commit_position`.
  Existing PostgreSQL event rows are migrated on startup so `transaction_id` becomes a durable Orisun logical commit position derived from event `global_id` ordering. PostgreSQL's `pg_current_xact_id()` is still stored internally in `pg_xact_id` for stable-prefix visibility checks, but it is no longer part of the public EventStore position.
- Existing PostgreSQL projector checkpoints and publisher checkpoints are remapped to the new logical positions during startup migration. Consumers that persisted Orisun positions outside the Orisun database should rebuild or remap those external checkpoints before resuming from them.

### Migration Notes

- Stop Orisun cleanly before upgrading so publisher and projector checkpoints are current.
- Back up PostgreSQL before first starting Orisun `0.3.0`.
- Start one Orisun `0.3.0` node first and allow migrations to complete for all configured boundaries before starting the rest of a cluster.
- PostgreSQL major upgrades no longer need to preserve PostgreSQL transaction IDs for Orisun correctness after this migration. `pg_xact_id` is treated as current-cluster-only metadata and stale values are cleared when detected.

### Fixed

- PostgreSQL subscriptions and publishers no longer depend on PostgreSQL transaction IDs remaining monotonic across major upgrades, dump/restore migrations, logical replication moves, or fresh cluster restores.
- Missing projector checkpoints now resume from the before-first position instead of `(0, 0)`, preventing first logical event skips.
- Added Postgres live-subscription E2E coverage for write-after-subscribe delivery.
