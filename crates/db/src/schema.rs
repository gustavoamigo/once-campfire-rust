//! The schema as `bin/rails db:prepare` would create it on PostgreSQL, and the connection
//! settings.
//!
//! `schema.sql` is `reference/db/schema.rb` in the PostgreSQL adapter's types: `t.integer` is
//! `integer`, `t.bigint` and ids are `bigint`, `t.datetime` is `timestamp` (microseconds, UTC,
//! without a zone, as Rails writes it), `t.string` is `character varying`. It is written to run
//! on ByteCaskDB's server as well as on PostgreSQL, so it differs from what the adapter would make
//! in four ways: ids are plain `bigint` keys that inserts name, as SQLite assigned them
//! (`Connection::next_rowid`), rather than `bigserial`; references to them (`*_id`, `integer` in
//! `schema.rb`) are `bigint` too, since ByteCaskDB's server joins columns of one type only;
//! `accounts.settings` is `text`, not `json`; and the GIN index is [`SEARCH_INDEX`], made only
//! where the server has GIN.
//! FTS5's `message_search_index` is a table of the same two columns, `rowid` and `body` (the
//! message's words, as FTS5 split them), searched with `to_tsvector('english', body)`
//! (see `models/message.rs`). Columns are in
//! alphabetical order, as a fresh `db:prepare` loads them. All queries in this crate name their columns, so both work: most read them
//! by name, and the hot models (`sql::columns!`) select a list of them and read by position in
//! that list, never by position over `*`.

use rails_compat::clock::Clock;
use rusqlite::{Connection, OptionalExtension, params};

use crate::error::{Error, Result};
use crate::time::Timestamp;

pub const SCHEMA_SQL: &str = include_str!("schema.sql");

/// Every migration in `reference/db/migrate`, oldest first.
#[rustfmt::skip]
pub const MIGRATION_VERSIONS: &[&str] = &[
    "20231215043540",
    "20231220143106",
    "20240110071740",
    "20240115124901",
    "20240130003150",
    "20240130213001",
    "20240131105830",
    "20240209110503",
    "20250825100957",
    "20250825100958",
    "20250825100959",
    "20251126092013",
    "20251126115722",
    "20251126130131",
    "20251212154340",
];

/// SHA1 of `reference/db/schema.rb`, which `db:schema:load` records in `ar_internal_metadata`.
pub const SCHEMA_SHA1: &str = "f75da8dad38bfb179ffd757bd7a7c2b3f818bc29";

/// The search index: GIN over the words of each message. Made with the schema where the server
/// supports it; ByteCaskDB's server has no GIN, and searches the table without an index.
pub const SEARCH_INDEX: &str =
    r#"CREATE INDEX "index_message_search_index_on_body" ON "message_search_index" USING gin (to_tsvector('english', "body"))"#;

/// Indexes this app adds to the Rails schema, created with it. Additive only, so the database
/// still works with the Rails image.
pub const ADDITIONS: &[&str] = &[
    // A room's messages are paged by `created_at` (`last_page`, `page_before`, `page_after`), and
    // with only `index_messages_on_room_id` every room page sorted the room's whole history:
    // 60 ms at 236k messages, against 0.02 ms with this index.
    r#"CREATE INDEX "index_messages_on_room_id_and_created_at" ON "messages" ("room_id", "created_at")"#,
    // A refresh asks for the room's messages updated since the page loaded (`page_updated_since`),
    // usually a handful, and with nothing on `updated_at` it walked the whole room by `created_at`
    // looking for them: 200 ms at 1M messages, against under 1 ms with this index.
    r#"CREATE INDEX "index_messages_on_room_id_and_updated_at" ON "messages" ("room_id", "updated_at")"#,
];

/// `timeout: 5000` in `config/database.yml`, SQLite's busy timeout, here the longest a statement
/// waits for a lock.
pub const LOCK_TIMEOUT_MS: u64 = 5000;

/// Per-connection settings. The connection already runs in UTC (`campfire_pg`).
pub fn configure_connection(conn: &Connection) -> Result<()> {
    // ByteCaskDB's server has no lock waits, and no lock_timeout.
    conn.execute_if_supported(&format!("SET lock_timeout = {LOCK_TIMEOUT_MS}"))?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Prepared {
    /// The database was empty; the schema was loaded.
    Loaded,
    /// The schema was already current.
    UpToDate,
}

/// `bin/rails db:prepare`: loads the schema into an empty database, or verifies an
/// existing one is fully migrated. We don't port migrations, so a database with pending
/// migrations is an error (boot the Rails image once to migrate it).
pub fn prepare(conn: &mut Connection, environment: &str, clock: &dyn Clock) -> Result<Prepared> {
    let prepared = if table_exists(conn, "schema_migrations")? {
        let pending = pending_migrations(conn)?;
        if !pending.is_empty() {
            return Err(Error::other(format!("pending migrations: {}", pending.join(", "))));
        }
        Prepared::UpToDate
    } else {
        load_schema(conn, environment, clock)?;
        Prepared::Loaded
    };
    Ok(prepared)
}

pub fn pending_migrations(conn: &Connection) -> Result<Vec<&'static str>> {
    let mut stmt = conn.prepare("SELECT 1 FROM schema_migrations WHERE version = ?")?;
    let mut pending = Vec::new();
    for version in MIGRATION_VERSIONS {
        if !stmt.exists([version])? {
            pending.push(*version);
        }
    }
    Ok(pending)
}

fn load_schema(conn: &mut Connection, environment: &str, clock: &dyn Clock) -> Result<()> {
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    tx.execute_batch(SCHEMA_SQL)?;
    for addition in ADDITIONS {
        tx.execute_batch(addition)?;
    }
    tx.execute_in_transaction_if_supported(SEARCH_INDEX)?;

    // `assume_migrated_upto_version` inserts the current version, then the rest newest first.
    for version in MIGRATION_VERSIONS.iter().rev() {
        tx.execute(r#"INSERT INTO "schema_migrations" ("version") VALUES (?)"#, [version])?;
    }

    set_internal_metadata(&tx, "environment", environment, Timestamp::from_jiff(clock.now()))?;
    set_internal_metadata(&tx, "schema_sha1", SCHEMA_SHA1, Timestamp::from_jiff(clock.now()))?;
    tx.commit()?;
    Ok(())
}

fn set_internal_metadata(conn: &Connection, key: &str, value: &str, now: Timestamp) -> Result<()> {
    let existing: Option<String> =
        conn.query_row(r#"SELECT "value" FROM "ar_internal_metadata" WHERE "key" = ?"#, [key], |r| r.get(0)).optional()?;
    match existing {
        None => {
            conn.execute(
                r#"INSERT INTO "ar_internal_metadata" ("key", "value", "created_at", "updated_at") VALUES (?, ?, ?, ?)"#,
                params![key, value, now, now],
            )?;
        }
        Some(current) if current != value => {
            conn.execute(r#"UPDATE "ar_internal_metadata" SET "value" = ?, "updated_at" = ? WHERE "key" = ?"#, params![value, now, key])?;
        }
        Some(_) => {}
    }
    Ok(())
}

/// Whether the table exists, asked by preparing a statement that reads it: ByteCaskDB's server
/// has no `information_schema`.
pub(crate) fn table_exists(conn: &Connection, name: &str) -> Result<bool> {
    match conn.prepare(&format!(r#"SELECT 1 FROM "{name}" LIMIT 0"#)) {
        Ok(_) => Ok(true),
        Err(error) if error.sqlstate() == Some(&rusqlite::SqlState::UNDEFINED_TABLE) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rails_compat::clock::SystemClock;

    const REFERENCE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../reference/db");

    #[test]
    fn schema_sha1_matches_reference_schema_rb() {
        use sha1::{Digest, Sha1};
        let contents = std::fs::read(format!("{REFERENCE}/schema.rb")).unwrap();
        assert_eq!(hex::encode(Sha1::digest(contents)), SCHEMA_SHA1);
    }

    #[test]
    fn migration_versions_match_reference_migrations() {
        let mut versions: Vec<String> = std::fs::read_dir(format!("{REFERENCE}/migrate"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().split('_').next().unwrap().to_string())
            .collect();
        versions.sort();
        assert_eq!(versions, MIGRATION_VERSIONS);
    }

    #[test]
    fn prepare_loads_then_is_idempotent() {
        let mut conn = Connection::open_scratch().unwrap();
        assert_eq!(prepare(&mut conn, "production", &SystemClock).unwrap(), Prepared::Loaded);
        assert_eq!(prepare(&mut conn, "production", &SystemClock).unwrap(), Prepared::UpToDate);

        let latest: String = conn.query_row("SELECT max(version) FROM schema_migrations", [], |r| r.get(0)).unwrap();
        assert_eq!(latest, "20251212154340");
        let sha: String = conn.query_row("SELECT value FROM ar_internal_metadata WHERE key = 'schema_sha1'", [], |r| r.get(0)).unwrap();
        assert_eq!(sha, SCHEMA_SHA1);
        conn.execute("INSERT INTO message_search_index(rowid, body) VALUES (1, 'running dogs')", []).unwrap();
        let hit: i64 = conn
            .query_row(
                "SELECT rowid FROM message_search_index WHERE to_tsvector('english', body) @@ to_tsquery('english', 'run')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(hit, 1, "English stemming");
    }

    /// The plan PostgreSQL picks when it may not scan a whole table (nor, with `sorts: false`,
    /// sort what an index could have given in order), which on these empty tables shows whether
    /// an index serves the query. `None` on ByteCaskDB's server, which has neither planner
    /// settings nor `EXPLAIN`: these tests are about PostgreSQL's plans.
    fn query_plan(conn: &Connection, sql: &str, params: impl rusqlite::Params, sorts: bool) -> Option<String> {
        if !conn.execute_if_supported("SET enable_seqscan = off").unwrap() {
            return None;
        }
        if !sorts {
            conn.execute_batch("SET enable_sort = off").unwrap();
        }
        let mut stmt = conn.prepare(&format!("EXPLAIN (COSTS OFF) {sql}")).unwrap();
        let rows = stmt.query_map(params, |r| r.get::<_, String>(0)).unwrap();
        let plan = rows.map(|r| r.unwrap()).collect::<Vec<_>>().join("; ");
        conn.execute_batch("RESET enable_seqscan; RESET enable_sort").unwrap();
        Some(plan)
    }

    #[test]
    fn prepare_adds_the_room_paging_index() {
        let last_page = r#"SELECT * FROM "messages" WHERE "room_id" = 1 ORDER BY "created_at" DESC LIMIT 40"#;
        let mut conn = Connection::open_scratch().unwrap();
        prepare(&mut conn, "production", &SystemClock).unwrap();
        let Some(plan) = query_plan(&conn, last_page, [], false) else { return };
        assert!(plan.contains("index_messages_on_room_id_and_created_at") && !plan.contains("Sort"), "{plan}");
    }

    /// A refresh finds the few messages updated since through `updated_at`, rather than walking
    /// the room by `created_at` looking for them.
    #[test]
    fn prepare_adds_the_refresh_index() {
        let updated_since = crate::models::message::page_updated_since_sql(0);
        let mut conn = Connection::open_scratch().unwrap();
        prepare(&mut conn, "production", &SystemClock).unwrap();
        let Some(plan) = query_plan(&conn, &updated_since, rusqlite::params![1, "2026-01-01 00:00:00"], true) else { return };
        assert!(plan.contains("index_messages_on_room_id_and_updated_at") && plan.contains("(updated_at > "), "{plan}");
    }

    #[test]
    fn prepare_reports_pending_migrations() {
        let mut conn = Connection::open_scratch().unwrap();
        prepare(&mut conn, "production", &SystemClock).unwrap();
        conn.execute("DELETE FROM schema_migrations WHERE version = '20251212154340'", []).unwrap();
        assert!(prepare(&mut conn, "production", &SystemClock).is_err());
    }
}
