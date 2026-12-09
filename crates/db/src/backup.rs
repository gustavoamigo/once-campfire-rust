//! Backups as SQLite databases, the format the reference's backups had (`script/admin/prepare-backup`
//! used SQLite's online backup API): a table per table of the schema, column for column, ids
//! included. [`write`] makes one from the live database, on PostgreSQL or ByteCaskDB's server,
//! which has no `pg_dump`; [`load`] copies one into a database. Parity seeds, which the reference
//! Rails app writes (`parity/bin/seed`), are loaded the same way, so seeded tests start from rows
//! Ruby made.

use std::collections::BTreeMap;
use std::path::Path;

use rails_compat::clock::SystemClock;
use rusqlite::Connection;
use rusqlite::types::Value;

use crate::error::{Error, Result};
use crate::schema::{self, SCHEMA_SQL, table_exists};

/// Writes every table of the schema, read from one snapshot, into a new SQLite database at
/// `target`, which must not exist. A column's values keep their SQLite types (timestamps are text,
/// as Rails writes them), so the file is what the reference's own backup would hold.
pub fn write(conn: &Connection, target: &Path) -> Result<()> {
    let mut sink = sqlite::Connection::open(target).map_err(|e| sqlite_error(target, e))?;
    // One snapshot for every table: PostgreSQL's REPEATABLE READ; ByteCaskDB's server reads a
    // transaction's statements from one snapshot at every level.
    conn.execute_batch("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")?;
    let copied = copy_tables(conn, &mut sink, target);
    let ended = conn.execute_batch(if copied.is_ok() { "COMMIT" } else { "ROLLBACK" });
    copied?;
    ended?;
    sink.close().map_err(|(_, e)| sqlite_error(target, e))
}

fn copy_tables(conn: &Connection, sink: &mut sqlite::Connection, target: &Path) -> Result<()> {
    let tx = sink.transaction().map_err(|e| sqlite_error(target, e))?;
    for table in schema_tables() {
        let columns = table_columns(conn, &table)?;
        let list = columns.iter().map(|c| format!(r#""{c}""#)).collect::<Vec<_>>().join(", ");
        tx.execute_batch(&format!(r#"CREATE TABLE "{table}" ({list})"#)).map_err(|e| sqlite_error(target, e))?;
        let insert = format!(r#"INSERT INTO "{table}" ({list}) VALUES ({})"#, crate::sql::placeholders(columns.len()));
        let mut insert = tx.prepare(&insert).map_err(|e| sqlite_error(target, e))?;
        let rows = crate::query_all(conn, &format!(r#"SELECT {list} FROM "{table}""#), [], |row| {
            (0..columns.len()).map(|i| row.get::<_, Value>(i)).collect::<rusqlite::Result<Vec<_>>>()
        })?;
        for row in rows {
            insert.execute(sqlite::params_from_iter(row.into_iter().map(to_sqlite))).map_err(|e| sqlite_error(target, e))?;
        }
    }
    tx.commit().map_err(|e| sqlite_error(target, e))
}

/// The schema's tables, in the order it creates them.
fn schema_tables() -> Vec<String> {
    SCHEMA_SQL
        .lines()
        .filter_map(|line| line.strip_prefix(r#"CREATE TABLE ""#))
        .filter_map(|rest| rest.split_once('"').map(|(name, _)| name.to_owned()))
        .collect()
}

fn to_sqlite(value: Value) -> sqlite::types::Value {
    use sqlite::types::Value as Sqlite;
    match value {
        Value::Null => Sqlite::Null,
        Value::Integer(i) => Sqlite::Integer(i),
        Value::Real(r) => Sqlite::Real(r),
        Value::Text(t) => Sqlite::Text(t),
        Value::Blob(b) => Sqlite::Blob(b),
    }
}

/// Loads the schema into the database at `url`, then every row of the SQLite database at
/// `sqlite`, a backup or a parity seed, in one transaction, without checking foreign keys. Each
/// table of the schema the file has is emptied and filled from it, `schema_migrations` and
/// `ar_internal_metadata` included. A seed's FTS5 index is read through its virtual table, so
/// `message_search_index` gets the same rowids and bodies; the word index is made from them when
/// the file has none, as a seed doesn't.
pub fn load(url: &str, sqlite: &Path) -> Result<()> {
    let source =
        sqlite::Connection::open_with_flags(sqlite, sqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(|e| sqlite_error(sqlite, e))?;
    let mut conn = Connection::connect(url)?;
    schema::prepare(&mut conn, "production", &SystemClock)?;

    // The seed's tables the schema has too: not FTS5's shadow tables or `sqlite_sequence`.
    let mut tables = Vec::new();
    for table in source_tables(&source).map_err(|e| sqlite_error(sqlite, e))? {
        if table_exists(&conn, &table)? {
            tables.push(table);
        }
    }

    let has_words = tables.iter().any(|t| t == "message_search_words");
    let tx = conn.transaction()?;
    // Foreign keys aren't checked, as in Rails' `disable_referential_integrity`: tables fill in
    // any order, and the `default` seed keeps a message whose author row is gone on purpose.
    // Like Rails' PostgreSQL adapter, this needs a superuser. ByteCaskDB's server doesn't
    // enforce foreign keys, and refuses the setting.
    tx.execute_in_transaction_if_supported("SET LOCAL session_replication_role = replica")?;
    for table in tables {
        let columns = table_columns(&tx, &table)?;
        tx.execute(&format!(r#"DELETE FROM "{table}""#), [])?;
        for row in seed_rows(&source, &table, &columns).map_err(|e| sqlite_error(sqlite, e))? {
            insert_row(&tx, &table, &row)?;
        }
    }
    // The word index isn't in a seed (FTS5 kept its words itself): made from the copied bodies.
    if !has_words {
        index_bodies(&tx)?;
    }
    tx.commit()?;
    Ok(())
}

fn index_bodies(tx: &Connection) -> Result<()> {
    let bodies: Vec<(i64, String)> = crate::query_all(tx, r#"SELECT "rowid", "body" FROM "message_search_index""#, [], |r| {
        Ok((r.get(0)?, r.get::<_, Option<String>>(1)?.unwrap_or_default()))
    })?;
    for (message_id, body) in bodies {
        crate::models::message::index_words(tx, message_id, &body)?;
    }
    Ok(())
}

fn source_tables(source: &sqlite::Connection) -> sqlite::Result<Vec<String>> {
    let mut stmt = source.prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")?;
    let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
    rows.collect()
}

fn seed_rows(source: &sqlite::Connection, table: &str, columns: &[String]) -> sqlite::Result<Vec<BTreeMap<String, Value>>> {
    let list = columns.iter().map(|c| format!(r#""{c}""#)).collect::<Vec<_>>().join(", ");
    let mut stmt = source.prepare(&format!(r#"SELECT {list} FROM "{table}""#))?;
    let rows = stmt.query_map([], |row| {
        let mut values = BTreeMap::new();
        for (i, column) in columns.iter().enumerate() {
            values.insert(column.clone(), value(row.get(i)?));
        }
        Ok(values)
    })?;
    rows.collect()
}

fn value(value: sqlite::types::Value) -> Value {
    use sqlite::types::Value as Sqlite;
    match value {
        Sqlite::Null => Value::Null,
        Sqlite::Integer(i) => Value::Integer(i),
        Sqlite::Real(r) => Value::Real(r),
        Sqlite::Text(t) => Value::Text(t),
        Sqlite::Blob(b) => Value::Blob(b),
    }
}

fn sqlite_error(path: &Path, error: sqlite::Error) -> Error {
    Error::other(format!("{}: {error}", path.display()))
}

pub(crate) fn insert_row(conn: &Connection, table: &str, row: &BTreeMap<String, Value>) -> Result<()> {
    let columns: Vec<String> = row.keys().map(|c| format!(r#""{c}""#)).collect();
    let sql = format!(r#"INSERT INTO "{table}" ({}) VALUES ({})"#, columns.join(", "), crate::sql::placeholders(row.len()));
    conn.execute(&sql, rusqlite::params_from_iter(row.values()))?;
    Ok(())
}

/// The table's columns, in order, as a statement over `*` describes them: ByteCaskDB's server
/// has no `information_schema`.
pub(crate) fn table_columns(conn: &Connection, table: &str) -> Result<Vec<String>> {
    let stmt = conn.prepare(&format!(r#"SELECT * FROM "{table}" LIMIT 0"#))?;
    Ok(stmt.column_names().into_iter().map(str::to_owned).collect())
}
