//! The part of rusqlite's API that Campfire uses, on PostgreSQL through `tokio-postgres`, blocking.
//!
//! The workspace depends on this crate under the name `rusqlite`, so the models keep their
//! upstream code: `?` placeholders, positional `row.get(i)`, `ToSql`/`FromSql` over five values.
//! What differs is what PostgreSQL makes differ, and stays visible at the call sites: there is no
//! `last_insert_rowid` (use `RETURNING`), no in-memory database, no backup or WAL hooks, and
//! errors carry a SQLSTATE rather than a SQLite code.
//!
//! A connection is not `Sync`: like rusqlite's, it belongs to one thread at a time.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt;

pub use tokio_postgres::error::SqlState;

use client::block_on;

mod client;
mod scratch;
mod sql;
pub mod types;
mod wire;

pub use scratch::ScratchDatabase;
use types::{FromSql, FromSqlError, ValueRef};
pub use types::{ToSql, Value};
use wire::{Param, Raw};

#[derive(Debug)]
pub enum Error {
    Postgres(tokio_postgres::Error),
    Io(std::io::Error),
    QueryReturnedNoRows,
    InvalidColumnIndex(usize),
    InvalidColumnName(String),
    InvalidColumnType(usize, String, types::Type),
    IntegralValueOutOfRange(usize, i64),
    FromSqlConversionFailure(usize, types::Type, Box<dyn std::error::Error + Send + Sync>),
    ToSqlConversionFailure(Box<dyn std::error::Error + Send + Sync>),
    /// A column of a type with no conversion to the five values.
    ColumnDecode(usize, Box<dyn std::error::Error + Send + Sync>),
    InvalidParameterCount(usize, usize),
}

impl Error {
    /// The SQLSTATE the server answered with.
    pub fn sqlstate(&self) -> Option<&SqlState> {
        match self {
            Error::Postgres(e) => e.code(),
            _ => None,
        }
    }

    /// A unique index or primary key refused the write (`23505`).
    pub fn is_unique_violation(&self) -> bool {
        self.sqlstate() == Some(&SqlState::UNIQUE_VIOLATION)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Postgres(e) => match e.as_db_error() {
                Some(db) => write!(f, "{}: {}", db.code().code(), db.message()),
                None => e.fmt(f),
            },
            Error::Io(e) => e.fmt(f),
            Error::QueryReturnedNoRows => f.write_str("Query returned no rows"),
            Error::InvalidColumnIndex(i) => write!(f, "Invalid column index: {i}"),
            Error::InvalidColumnName(n) => write!(f, "Invalid column name: {n}"),
            Error::InvalidColumnType(i, n, t) => write!(f, "Invalid column type {t} at index: {i}, name: {n}"),
            Error::IntegralValueOutOfRange(i, v) => write!(f, "Integer {v} out of range at index {i}"),
            Error::FromSqlConversionFailure(i, t, e) => write!(f, "Conversion error from type {t} at index: {i}, {e}"),
            Error::ToSqlConversionFailure(e) => e.fmt(f),
            Error::ColumnDecode(i, e) => write!(f, "Cannot read column {i}: {e}"),
            Error::InvalidParameterCount(given, expected) => {
                write!(f, "Wrong number of parameters passed to query. Got {given}, needed {expected}")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Postgres(e) => Some(e),
            Error::Io(e) => Some(e),
            Error::FromSqlConversionFailure(_, _, e) | Error::ToSqlConversionFailure(e) | Error::ColumnDecode(_, e) => Some(&**e),
            _ => None,
        }
    }
}

impl From<tokio_postgres::Error> for Error {
    fn from(e: tokio_postgres::Error) -> Self {
        Error::Postgres(e)
    }
}

/// rusqlite's default.
const DEFAULT_CACHE_CAPACITY: usize = 16;

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A connection, with its own cache of prepared statements.
pub struct Connection {
    client: tokio_postgres::Client,
    cache: RefCell<HashMap<String, tokio_postgres::Statement>>,
    cache_capacity: Cell<usize>,
    /// The database [`Connection::open_scratch`] made, dropped after the client disconnects.
    scratch: Option<ScratchDatabase>,
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection").finish_non_exhaustive()
    }
}

impl Connection {
    /// Connects with a libpq-style string or URL. The session runs in UTC, so `timestamptz`
    /// values and `now()` read as the UTC text Rails stores.
    pub fn connect(params: &str) -> Result<Self> {
        let client = client::connect(params)?;
        let conn = Connection { client, cache: RefCell::default(), cache_capacity: Cell::new(DEFAULT_CACHE_CAPACITY), scratch: None };
        // ByteCaskDB's server runs in UTC only, and takes no SET of it.
        let zone: String = conn.query_row("SHOW TimeZone", [], |row| row.get(0))?;
        if zone != "UTC" {
            conn.execute_batch("SET TIME ZONE 'UTC'")?;
        }
        Ok(conn)
    }

    /// The id SQLite gives a row inserted without one: one past the table's largest `id`, or 1.
    /// The schema has no identity columns or sequences, which ByteCaskDB's server lacks, so
    /// inserts name their id. The caller inserts it in the same transaction; a concurrent writer
    /// taking the same id makes one insert fail with `23505`, where SQLite's single writer never
    /// raced.
    pub fn next_rowid(&self, table: &str) -> Result<i64> {
        let last: Option<i64> =
            self.query_row(&format!(r#"SELECT "id" FROM "{table}" ORDER BY "id" DESC LIMIT 1"#), [], |row| row.get(0)).optional()?;
        Ok(last.map_or(1, |id| id + 1))
    }

    /// Runs a statement only PostgreSQL needs, such as `SET lock_timeout` or a GIN index, outside
    /// a transaction: `false`, with nothing changed, when the server doesn't support it. ByteCaskDB's
    /// server answers `0A000` for what it refuses and `42601` for syntax it hasn't built; on
    /// PostgreSQL a `42601` would hide a typo, so the statements given here are each exercised by
    /// the tests on PostgreSQL.
    pub fn execute_if_supported(&self, sql: &str) -> Result<bool> {
        match self.execute_batch(sql) {
            Ok(()) => Ok(true),
            Err(error) if matches!(error.sqlstate(), Some(&SqlState::FEATURE_NOT_SUPPORTED | &SqlState::SYNTAX_ERROR)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// [`Connection::execute_if_supported`] inside a transaction, under a savepoint so that a
    /// refusal leaves the transaction usable.
    pub fn execute_in_transaction_if_supported(&self, sql: &str) -> Result<bool> {
        self.execute_batch("SAVEPOINT if_supported")?;
        let supported = self.execute_if_supported(sql);
        match supported {
            Ok(true) => self.execute_batch("RELEASE SAVEPOINT if_supported")?,
            _ => self.execute_batch("ROLLBACK TO SAVEPOINT if_supported; RELEASE SAVEPOINT if_supported")?,
        }
        supported
    }

    /// A connection to an empty database of its own, dropped with the connection: what tests
    /// opened `:memory:` for.
    pub fn open_scratch() -> Result<Self> {
        let scratch = ScratchDatabase::create()?;
        let mut conn = Connection::connect(scratch.url())?;
        conn.scratch = Some(scratch);
        Ok(conn)
    }

    /// Runs statements with no parameters, separated by `;`, one query each: ByteCaskDB's server
    /// takes one statement per query. Outside a transaction each commits on its own, where
    /// PostgreSQL ran a batch as one; the app's batches are single settings, or run in a
    /// transaction.
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        for statement in sql::split_statements(sql) {
            block_on(self.client.batch_execute(&statement))?;
        }
        Ok(())
    }

    pub fn execute<P: Params>(&self, sql: &str, params: P) -> Result<usize> {
        self.prepare(sql)?.execute(params)
    }

    pub fn query_row<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> Result<T>,
    {
        self.prepare(sql)?.query_row(params, f)
    }

    pub fn prepare(&self, sql: &str) -> Result<Statement<'_>> {
        let translated = sql::translate(sql);
        let inner = block_on(self.client.prepare(&translated))?;
        Ok(Statement { conn: self, inner, sql: sql.to_owned() })
    }

    /// Like [`Connection::prepare`], kept prepared for the connection's lifetime.
    pub fn prepare_cached(&self, sql: &str) -> Result<Statement<'_>> {
        if let Some(inner) = self.cache.borrow().get(sql) {
            return Ok(Statement { conn: self, inner: inner.clone(), sql: sql.to_owned() });
        }
        let statement = self.prepare(sql)?;
        let mut cache = self.cache.borrow_mut();
        // Full, it starts over rather than tracking use: the statements that matter are back
        // after a page or two.
        if cache.len() >= self.cache_capacity.get() {
            cache.clear();
        }
        cache.insert(sql.to_owned(), statement.inner.clone());
        Ok(statement)
    }

    pub fn set_prepared_statement_cache_capacity(&self, capacity: usize) {
        self.cache_capacity.set(capacity);
    }

    /// Forgets the prepared statements, as after a schema change that alters a cached query's
    /// result type.
    pub fn flush_prepared_statement_cache(&self) {
        self.cache.borrow_mut().clear();
    }

    pub fn transaction(&mut self) -> Result<Transaction<'_>> {
        Transaction::new_unchecked(self, TransactionBehavior::Deferred)
    }

    pub fn transaction_with_behavior(&mut self, behavior: TransactionBehavior) -> Result<Transaction<'_>> {
        Transaction::new_unchecked(self, behavior)
    }

    pub fn is_closed(&self) -> bool {
        self.client.is_closed()
    }

    fn run(&self, statement: &tokio_postgres::Statement, params: Vec<Value>) -> Result<Vec<tokio_postgres::Row>> {
        let expected = statement.params().len();
        if params.len() != expected {
            return Err(Error::InvalidParameterCount(params.len(), expected));
        }
        let params: Vec<Param> = params.into_iter().map(Param).collect();
        let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params.iter().map(|p| p as _).collect();
        Ok(block_on(self.client.query(statement, &refs))?)
    }

    fn run_execute(&self, statement: &tokio_postgres::Statement, params: Vec<Value>) -> Result<u64> {
        let expected = statement.params().len();
        if params.len() != expected {
            return Err(Error::InvalidParameterCount(params.len(), expected));
        }
        let params: Vec<Param> = params.into_iter().map(Param).collect();
        let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params.iter().map(|p| p as _).collect();
        Ok(block_on(self.client.execute(statement, &refs))?)
    }
}

/// SQLite's transaction kinds. PostgreSQL has one: a transaction takes its row locks as it
/// writes, so `Immediate` and `Exclusive` begin the same transaction as `Deferred`. Where SQLite
/// needed `IMMEDIATE` to avoid a deadlock between two upgrading readers, Campfire writes through
/// one writer, which leaves nothing to conflict with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionBehavior {
    Deferred,
    Immediate,
    Exclusive,
}

/// A transaction that rolls back when dropped without [`Transaction::commit`].
pub struct Transaction<'conn> {
    conn: &'conn Connection,
    open: bool,
}

impl<'conn> Transaction<'conn> {
    /// Begins a transaction on a shared connection, as rusqlite's does without checking that
    /// none is open already.
    pub fn new_unchecked(conn: &'conn Connection, _behavior: TransactionBehavior) -> Result<Self> {
        conn.execute_batch("BEGIN")?;
        Ok(Self { conn, open: true })
    }

    pub fn commit(mut self) -> Result<()> {
        self.open = false;
        self.conn.execute_batch("COMMIT")
    }

    pub fn rollback(mut self) -> Result<()> {
        self.open = false;
        self.conn.execute_batch("ROLLBACK")
    }
}

impl std::ops::Deref for Transaction<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.conn
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if self.open {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
    }
}

/// A prepared statement. Its rows are fetched whole when it runs, so the connection is free
/// again while they are read.
pub struct Statement<'conn> {
    conn: &'conn Connection,
    inner: tokio_postgres::Statement,
    sql: String,
}

impl<'conn> Statement<'conn> {
    /// Rows the statement changed.
    pub fn execute<P: Params>(&mut self, params: P) -> Result<usize> {
        let n = self.conn.run_execute(&self.inner, params.into_values()?)?;
        Ok(usize::try_from(n).unwrap_or(usize::MAX))
    }

    pub fn query<P: Params>(&mut self, params: P) -> Result<Rows<'_>> {
        let rows = self.conn.run(&self.inner, params.into_values()?)?;
        Ok(Rows { stmt: self, rows: rows.into_iter(), current: None })
    }

    pub fn query_map<T, P, F>(&mut self, params: P, f: F) -> Result<MappedRows<'_, F>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> Result<T>,
    {
        Ok(MappedRows { rows: self.query(params)?, map: f })
    }

    pub fn query_row<T, P, F>(&mut self, params: P, f: F) -> Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> Result<T>,
    {
        let mut rows = self.query(params)?;
        match rows.next()? {
            Some(row) => f(row),
            None => Err(Error::QueryReturnedNoRows),
        }
    }

    pub fn exists<P: Params>(&mut self, params: P) -> Result<bool> {
        Ok(self.query(params)?.next()?.is_some())
    }

    pub fn column_count(&self) -> usize {
        self.inner.columns().len()
    }

    pub fn column_name(&self, i: usize) -> Result<&str> {
        self.inner.columns().get(i).map(tokio_postgres::Column::name).ok_or(Error::InvalidColumnIndex(i))
    }

    pub fn column_names(&self) -> Vec<&str> {
        self.inner.columns().iter().map(tokio_postgres::Column::name).collect()
    }

    pub fn column_index(&self, name: &str) -> Result<usize> {
        self.inner
            .columns()
            .iter()
            .position(|c| c.name().eq_ignore_ascii_case(name))
            .ok_or_else(|| Error::InvalidColumnName(name.to_owned()))
    }

    /// The statement's SQL as written, with `?` placeholders (rusqlite's has the values filled in).
    pub fn expanded_sql(&self) -> Option<String> {
        Some(self.sql.clone())
    }
}

/// A statement's result rows, read one at a time with [`Rows::next`].
pub struct Rows<'stmt> {
    stmt: &'stmt Statement<'stmt>,
    rows: std::vec::IntoIter<tokio_postgres::Row>,
    current: Option<Row<'stmt>>,
}

impl<'stmt> Rows<'stmt> {
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<&Row<'stmt>>> {
        self.current = match self.rows.next() {
            Some(row) => Some(Row::decode(self.stmt, &row)?),
            None => None,
        };
        Ok(self.current.as_ref())
    }

    pub fn mapped<T, F: FnMut(&Row<'_>) -> Result<T>>(self, map: F) -> MappedRows<'stmt, F> {
        MappedRows { rows: self, map }
    }
}

pub struct MappedRows<'stmt, F> {
    rows: Rows<'stmt>,
    map: F,
}

impl<T, F: FnMut(&Row<'_>) -> Result<T>> Iterator for MappedRows<'_, F> {
    type Item = Result<T>;

    fn next(&mut self) -> Option<Result<T>> {
        match self.rows.next() {
            Ok(Some(row)) => Some((self.map)(row)),
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }
}

/// One result row, its columns already read as [`Value`]s.
pub struct Row<'stmt> {
    stmt: &'stmt Statement<'stmt>,
    values: Vec<Value>,
}

impl<'stmt> Row<'stmt> {
    fn decode(stmt: &'stmt Statement<'stmt>, row: &tokio_postgres::Row) -> Result<Self> {
        let values = row
            .columns()
            .iter()
            .enumerate()
            .map(|(i, column)| {
                let raw: Raw<'_> = row.try_get(i)?;
                wire::decode(column.type_(), raw).map_err(|e| Error::ColumnDecode(i, e))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Row { stmt, values })
    }

    pub fn get<I: RowIndex, T: FromSql>(&self, idx: I) -> Result<T> {
        let i = idx.idx(self.stmt)?;
        let value = self.values[i].as_ref();
        T::column_result(value).map_err(|e| match e {
            FromSqlError::InvalidType => {
                Error::InvalidColumnType(i, self.stmt.column_name(i).unwrap_or_default().to_owned(), value.data_type())
            }
            FromSqlError::OutOfRange(v) => Error::IntegralValueOutOfRange(i, v),
            FromSqlError::Other(e) => Error::FromSqlConversionFailure(i, value.data_type(), e),
        })
    }

    pub fn get_unwrap<I: RowIndex, T: FromSql>(&self, idx: I) -> T {
        match self.get(idx) {
            Ok(v) => v,
            Err(e) => panic!("{e}"),
        }
    }

    pub fn get_ref<I: RowIndex>(&self, idx: I) -> Result<ValueRef<'_>> {
        Ok(self.values[idx.idx(self.stmt)?].as_ref())
    }
}

impl<'stmt> AsRef<Statement<'stmt>> for Row<'stmt> {
    fn as_ref(&self) -> &Statement<'stmt> {
        self.stmt
    }
}

pub trait RowIndex {
    fn idx(&self, stmt: &Statement<'_>) -> Result<usize>;
}

impl RowIndex for usize {
    fn idx(&self, stmt: &Statement<'_>) -> Result<usize> {
        if *self < stmt.column_count() { Ok(*self) } else { Err(Error::InvalidColumnIndex(*self)) }
    }
}

impl RowIndex for &str {
    fn idx(&self, stmt: &Statement<'_>) -> Result<usize> {
        stmt.column_index(self)
    }
}

/// What a statement's placeholders are bound to.
pub trait Params {
    fn into_values(self) -> Result<Vec<Value>>;
}

fn values<'a>(params: impl IntoIterator<Item = &'a (dyn ToSql + 'a)>) -> Result<Vec<Value>> {
    params.into_iter().map(|p| p.to_sql().map(types::ToSqlOutput::into_value)).collect()
}

impl Params for () {
    fn into_values(self) -> Result<Vec<Value>> {
        Ok(Vec::new())
    }
}

impl Params for &[&dyn ToSql] {
    fn into_values(self) -> Result<Vec<Value>> {
        values(self.iter().copied())
    }
}

impl Params for [&dyn ToSql; 0] {
    fn into_values(self) -> Result<Vec<Value>> {
        Ok(Vec::new())
    }
}

macro_rules! array_params {
    ($($n:literal)+) => {$(
        impl<T: ToSql> Params for [T; $n] {
            fn into_values(self) -> Result<Vec<Value>> {
                values(self.iter().map(|p| p as &dyn ToSql))
            }
        }

        impl<T: ToSql + ?Sized> Params for &[&T; $n] {
            fn into_values(self) -> Result<Vec<Value>> {
                values(self.iter().map(|p| p as &dyn ToSql))
            }
        }
    )+};
}
array_params!(1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32);

macro_rules! tuple_params {
    ($(($($t:ident $i:tt),+))+) => {$(
        impl<$($t: ToSql),+> Params for ($($t,)+) {
            fn into_values(self) -> Result<Vec<Value>> {
                values([$(&self.$i as &dyn ToSql),+])
            }
        }
    )+};
}
tuple_params! {
    (A 0)
    (A 0, B 1)
    (A 0, B 1, C 2)
    (A 0, B 1, C 2, D 3)
    (A 0, B 1, C 2, D 3, E 4)
    (A 0, B 1, C 2, D 3, E 4, F 5)
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6)
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7)
}

/// Binds each item of an iterator, in order.
pub struct ParamsFromIter<I>(I);

pub fn params_from_iter<I>(iter: I) -> ParamsFromIter<I>
where
    I: IntoIterator,
    I::Item: ToSql,
{
    ParamsFromIter(iter)
}

impl<I> Params for ParamsFromIter<I>
where
    I: IntoIterator,
    I::Item: ToSql,
{
    fn into_values(self) -> Result<Vec<Value>> {
        self.0.into_iter().map(|p| p.to_sql().map(types::ToSqlOutput::into_value)).collect()
    }
}

#[macro_export]
macro_rules! params {
    () => {
        &[] as &[&dyn $crate::ToSql]
    };
    ($($param:expr),+ $(,)?) => {
        &[$(&$param as &dyn $crate::ToSql),+] as &[&dyn $crate::ToSql]
    };
}

pub trait OptionalExtension<T> {
    fn optional(self) -> Result<Option<T>>;
}

impl<T> OptionalExtension<T> for Result<T> {
    fn optional(self) -> Result<Option<T>> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e),
        }
    }
}
