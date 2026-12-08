//! Throwaway databases for tests, which SQLite gave as `:memory:` or a file in a temporary
//! directory.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::{Connection, Result};

/// Where scratch databases are created: a libpq-style connection string naming a role that may
/// `CREATE DATABASE`.
pub const URL_VARIABLE: &str = "CAMPFIRE_TEST_DATABASE_URL";
const DEFAULT_URL: &str = "host=127.0.0.1 user=postgres dbname=postgres";

/// An empty database of its own, dropped (with any connections still open to it) when this is.
#[derive(Debug)]
pub struct ScratchDatabase {
    name: String,
    server: String,
    url: String,
}

impl ScratchDatabase {
    pub fn create() -> Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let server = std::env::var(URL_VARIABLE).unwrap_or_else(|_| DEFAULT_URL.to_owned());
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.subsec_nanos());
        let name = format!("campfire_test_{}_{}_{nanos}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
        let admin = Connection::connect(&server)?;
        admin.execute_batch(&format!(r#"CREATE DATABASE "{name}" TEMPLATE template0 ENCODING 'UTF8'"#))?;
        // A later key replaces an earlier one, so this names the new database whatever `server` named.
        let url = format!("{server} dbname={name}");
        Ok(Self { name, server, url })
    }

    pub fn url(&self) -> &str {
        &self.url
    }
}

impl Drop for ScratchDatabase {
    fn drop(&mut self) {
        let dropped = Connection::connect(&self.server)
            .and_then(|admin| admin.execute_batch(&format!(r#"DROP DATABASE IF EXISTS "{}" WITH (FORCE)"#, self.name)));
        if let Err(error) = dropped {
            eprintln!("could not drop scratch database {}: {error}", self.name);
        }
    }
}
