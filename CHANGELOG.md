# Changelog

All notable, user-visible changes to konserve-jdbc are documented here.

## Unreleased

### Security
- **Secret-wrapped JDBC credentials.** The JDBC backend accepts Konserve
  `Secret` and `SecretRef` values and still accepts plain strings. The store
  keeps credentials wrapped, connection failures omit raw driver diagnostics,
  and pools use a process-local digest to distinguish credentials when sharing
  connections.
- **c3p0 0.9.5.5 → 0.15.1.** c3p0 0.9.5.5 and its mchange-commons-java 0.2.19 have
  remote-code-execution advisories (CVE-2026-27830, CVE-2026-55223 and two JNDI
  issues in mchange-commons). konserve-jdbc depends on c3p0 at runtime, so every
  consumer resolved them.
- next.jdbc 1.4.72, konserve 0.9.415, superv.async 0.3.56. The `:dev` drivers
  (PostgreSQL 42.7.15, H2 2.5.252, MySQL `com.mysql/mysql-connector-j` 9.7.0,
  SQL Server 13.6.3, Derby 10.17.1.0, SQLite 3.54.1.0) move past their advisories;
  they are not dependencies of the library. mssql-jdbc 10 and later encrypt by
  default (`encrypt=true`); against a server with a self-signed certificate,
  pass `trustServerCertificate=true` in a `:jdbcUrl`, e.g.
  `"sqlserver://user:pass@host/db?trustServerCertificate=true"`, as the tests
  now do. A driver property given as a key of a `:dbtype` spec does not reach
  the driver: `next.jdbc.connection/->pool` hands it to c3p0 as a bean property.

### Added
- **Conditional deletes (`k/dissoc` with `:expected-revision`).** The backing
  implements konserve's `PConditionalDeleteBackingStore` with one
  `DELETE ... WHERE id = ? AND meta = ?`, so the database compares and deletes in
  the same statement. `konserve.gc/sweep!` uses it: a key rewritten after it was
  listed is kept, and each key with a revision is deleted on its own (a `SELECT`
  and a `DELETE`) instead of in a batch. Requires konserve `0.9.429`.
- **Bounded GC sweeps: key pages and batch deletion.** The backing implements
  konserve's `PKeyPageBackingStore` and `PBatchDeleteBackingStore`, so
  `konserve.gc/sweep!` reads key metadata one page at a time (`:page-size`,
  default 1000) instead of listing the whole table, and deletes through
  `k/batch-dissoc`. A page is keyset pagination over the primary key
  (`WHERE id > ? ORDER BY id LIMIT n`, `TOP (n)` on SQL Server), the same query
  `k/keys` runs. A batch is one non-transactional `DELETE ... WHERE id IN (...)`
  per chunk (10000 keys on PostgreSQL/YugabyteDB, 1800 on SQL Server, 900
  elsewhere); missing rows count as deleted, and a chunk whose statement fails
  reports its keys as failed while the other chunks still run. A statement that
  deletes fewer rows than it was given (a row-level security policy, a trigger)
  has its surviving rows reported as failed, never as deleted. A page is not a
  snapshot. Requires konserve `0.9.407`.

### Fixed
- **SQL Server key listing compares the cursor as `varchar`.** The driver binds
  strings as `nvarchar`, so `id > ?` compared under different rules than
  `ORDER BY id` sorted, and a listing could skip a key at a batch boundary
  (and lost the index seek). The cursor is now cast to the column's type.
- **Works with konserve 0.9.385+.** konserve now probes the backing's
  `-store-exists?` on every connect and creates the store only when it is
  missing; the JDBC backing did not implement it, so every `connect-store` /
  `create-store` failed with `AbstractMethodError: JDBCTable._store_exists_QMARK_`.
  The backing now answers it with the same table probe `store-exists?` uses.
  Requires konserve `0.9.394`.

### Added
- **Conditional writes (`:expected-revision`).** The backing implements konserve's
  `PConditionalWrite` and `PSelfConditionalWrite`: a fenced write is one
  `UPDATE ... WHERE id = ? AND meta = ?`, so the database compares and writes in the
  same statement, and create-if-absent is an `INSERT` refused by the primary key.
  No version column and no schema change — existing tables work unchanged. Losing
  the comparison yields `{:type :konserve/revision-mismatch}`.

  The domain follows the database: `:global` for PostgreSQL, YugabyteDB, MySQL and
  SQL Server, `:machine` for SQLite and file-based H2, `:process` for in-memory H2.
  A `:dbtype` outside that set gets no domain and `:expected-revision` is refused
  rather than ignored. Requires konserve `0.9.378`+.

  Two dialect details, both measured rather than assumed: SQL Server's `varbinary`
  comparison ignores trailing zero bytes, so the statement compares `DATALENGTH`
  too; and SQLite reports a duplicate key with no SQLSTATE at all, so the refusal
  is recognised by its vendor code as well as by SQLSTATE class 23.

  Existing tables work unchanged, but an existing KEY carries no revision until it
  is written once: the token is part of the metadata this konserve version
  introduced, and konserve refuses to fence a key that predates it
  (`:konserve/revision-unavailable`) rather than guess that it is unchanged.

  Not fenceable, and each says so rather than ignoring the option: `bassoc`
  (konserve's own policy for binary values), `multi-assoc`, and `multi-dissoc`.

- **Read-miss-safe reads (one SELECT, no probe).** The JDBC backing implements
  konserve's `PReadMissSafe` and `-read-header` throws `store-key-not-found-ex` when
  the row is absent (the SELECT returns no rows). On a konserve that supports the
  marker the redundant `-blob-exists?` SELECT probe is dropped, so a read is one
  SELECT, and read-modify-write ops (`update-in` / `assoc-in` / `bassoc`) skip it too.
  Requires konserve `0.9.354`+.
- **Pool introspection and recovery.** `pool-status` returns a credential-free
  snapshot of the active pool registry (`:refs`, `:open?`, `:db-spec`).
  `remove-from-pool` retires a generation, so the next `connect-store` builds a
  fresh one while live stores keep working; the retired datasource closes after
  its final original holder releases it and is visible through
  `retired-pool-status`. `:validate-pool? true` probes an existing pool and
  rebuilds it if something closed it out of band. `release-pool!` is the
  spec-level counterpart of `release`.

### Fixed
- **Releasing one store no longer closes the pool every other store is using.**
  Pools are keyed by connection, not by table, so every store on a database shares
  one — but `release` closed that pool outright, leaving every co-tenant holding a
  dead DataSource. Reported downstream, where datahike's `create-database` /
  `delete-database` release their store when finished and took every other tenant
  on the server down with them. Pools are now reference counted: `connect-store`
  takes a reference, `release` gives one back, and the pool closes when the last
  holder lets go. `release` is idempotent per store and returns `:closed`,
  `:retained`, `:already-released` or `:absent`; `{:force? true}` restores the old
  unconditional close for process shutdown. A connect that fails after taking
  its reference (a bad table name, a privilege error) hands the reference back,
  and a store whose pool was closed out of band and rebuilt releases as `:stale`
  rather than closing the pool the new holders are using.
- **Leaked JVM shutdown hooks.** Every pool registered a shutdown hook that was
  never removed, so each connect/release cycle leaked a hook thread and kept a
  closed DataSource reachable. Hooks are now removed when the pool is closed.
- **Failed pool construction is cleaned up.** A datasource whose initial JDBC
  checkout fails is closed before the failure escapes, so retry loops do not
  accumulate c3p0 registry entries and helper threads.
- **Pool diagnostics redact credentials.** Usernames, passwords, access tokens,
  and URI user-info are omitted from registry snapshots, including credentials
  embedded inside `:jdbcUrl`.
- **`delete-store` on a `:jdbcUrl`-only config used the wrong dialect.** It built
  its backing from the raw spec, so the `postgres` → `postgresql` normalisation in
  `prepare-spec` never reached the DROP statement.
- **`-delete-store` no longer closes a pooled DataSource.** It closed whatever
  connection the backing held, which is a `ClassCastException` on a pool and would
  have shut every other tenant out; it now closes only a connection it owns.

### Changed
- konserve `0.9.376` → `0.9.378`, which refuses `:expected-revision` on
  `multi-get` and `multi-dissoc` centrally (konserve#175) and revokes a
  self-fenced domain under `:in-place? false` (konserve#176) — both of which this
  backend already defended locally. The local defences stay: a backing should not
  depend on the library above it for a property it can enforce itself.
- **`:config {:in-place? false}` is now refused at connect time.** It never worked
  on this backend — the layout renames `<key>.new` over `<key>`, but a rename is
  `UPDATE ... SET id = ?` and the primary key refuses it whenever the destination
  row exists, so the second write to any key failed. It would also have bypassed
  the fence silently. An explicit error replaces both.
- `konserve-jdbc.core/->JDBCTable` takes a fourth positional argument (the
  conditional-write read cache). Code that constructs the record directly rather
  than through `connect-store` needs updating; `connect-store` itself is
  unchanged.
- konserve `0.9.342` → `0.9.378`.
- Pool creation happens behind a per-database delay and outside the registry lock,
  so a thousand tenants connecting concurrently no longer serialise behind one JDBC
  handshake. c3p0 sizing keys (`:maxPoolSize`, `:checkoutTimeout`, …) passed in the
  store config are applied when the pool is built; they are not part of the pool
  key, so the first store to reach a database sets them and a later store asking for
  different values is logged and ignored.
- `:sync?` is no longer part of the pool key. It never affected the pool itself,
  and keying on it gave one database two pools as soon as sync and async stores
  were mixed, and made `release-pool!` / `remove-from-pool` miss the pool when
  handed the caller's own spec. Per-store lifecycle state rides in `JDBCTable`'s
  metadata rather than a further positional field.
