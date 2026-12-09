//! Parity seeds in the app's database. A seed is a SQLite database the reference Rails app writes
//! (`parity/bin/seed`), so both servers start from rows Ruby made; [`load`] copies one into an
//! empty database, row for row, ids included.

use std::collections::BTreeMap;
use std::path::Path;

use rails_compat::clock::SystemClock;
use rusqlite::Connection;
use rusqlite::types::Value;

use crate::error::{Error, Result};
use crate::fixtures::{insert_row, table_columns};
use crate::schema::{self, table_exists};

/// Loads the schema into the empty database at `url`, then every row of the seed at `sqlite`, in
/// one transaction, without checking foreign keys. Every table of the schema is filled from the
/// seed's table of the same name, `schema_migrations` and `ar_internal_metadata` included. The
/// seed's FTS5 index is read through its virtual table, so `message_search_index` gets the same
/// rowids and bodies.
pub fn load(url: &str, sqlite: &Path) -> Result<()> {
    let source =
        sqlite::Connection::open_with_flags(sqlite, sqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(|e| seed_error(sqlite, e))?;
    let mut conn = Connection::connect(url)?;
    schema::prepare(&mut conn, "production", &SystemClock)?;

    // The seed's tables the schema has too: not FTS5's shadow tables or `sqlite_sequence`.
    let mut tables = Vec::new();
    for table in seed_tables(&source).map_err(|e| seed_error(sqlite, e))? {
        if table_exists(&conn, &table)? {
            tables.push(table);
        }
    }

    let tx = conn.transaction()?;
    // Foreign keys aren't checked, as in Rails' `disable_referential_integrity`: tables fill in
    // any order, and the `default` seed keeps a message whose author row is gone on purpose.
    // Like Rails' PostgreSQL adapter, this needs a superuser. ByteCaskDB's server doesn't
    // enforce foreign keys, and refuses the setting.
    tx.execute_in_transaction_if_supported("SET LOCAL session_replication_role = replica")?;
    for table in tables {
        let columns = table_columns(&tx, &table)?;
        tx.execute(&format!(r#"DELETE FROM "{table}""#), [])?;
        for row in seed_rows(&source, &table, &columns).map_err(|e| seed_error(sqlite, e))? {
            insert_row(&tx, &table, &row)?;
        }
    }
    // The word index isn't in a seed (FTS5 kept its words itself): made from the copied bodies.
    let bodies: Vec<(i64, String)> = crate::query_all(&tx, r#"SELECT "rowid", "body" FROM "message_search_index""#, [], |r| {
        Ok((r.get(0)?, r.get::<_, Option<String>>(1)?.unwrap_or_default()))
    })?;
    for (message_id, body) in bodies {
        crate::models::message::index_words(&tx, message_id, &body)?;
    }
    tx.commit()?;
    Ok(())
}

fn seed_tables(source: &sqlite::Connection) -> sqlite::Result<Vec<String>> {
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

fn seed_error(path: &Path, error: sqlite::Error) -> Error {
    Error::other(format!("{}: {error}", path.display()))
}
