//! Throwaway databases for tests, which SQLite gave as `:memory:` or a file in a temporary
//! directory.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};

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
    alone: bool,
}

/// How many scratch databases of this process are live, and whether one of them is alone.
struct Gate {
    shared: usize,
    alone: bool,
}

static GATE: Mutex<Gate> = Mutex::new(Gate { shared: 0, alone: false });
static GATE_CHANGED: Condvar = Condvar::new();

impl ScratchDatabase {
    pub fn create() -> Result<Self> {
        Self::enter(false);
        Self::make(false)
    }

    /// A scratch database that is the only one of this process while it lives: it waits for the
    /// others to be dropped, and new ones wait for it. For tests of what sees the whole server,
    /// such as `pg_current_snapshot()`, which every commit to any database moves. Other test
    /// processes on the same server are not held off.
    pub fn create_alone() -> Result<Self> {
        Self::enter(true);
        Self::make(true)
    }

    fn enter(alone: bool) {
        let gate = GATE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut gate =
            GATE_CHANGED.wait_while(gate, |gate| gate.alone || (alone && gate.shared > 0)).unwrap_or_else(|poisoned| poisoned.into_inner());
        if alone {
            gate.alone = true;
        } else {
            gate.shared += 1;
        }
    }

    fn leave(&self) {
        let mut gate = GATE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.alone {
            gate.alone = false;
        } else {
            gate.shared -= 1;
        }
        GATE_CHANGED.notify_all();
    }

    fn make(alone: bool) -> Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let server = std::env::var(URL_VARIABLE).unwrap_or_else(|_| DEFAULT_URL.to_owned());
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.subsec_nanos());
        let name = format!("campfire_test_{}_{}_{nanos}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
        let url = format!("{server} dbname={name}");
        // Built before the database, so that a failure below still leaves the gate.
        let database = Self { name, server, url, alone };
        let admin = Connection::connect(&database.server)?;
        admin.execute_batch(&format!(r#"CREATE DATABASE "{}" TEMPLATE template0 ENCODING 'UTF8'"#, database.name))?;
        // A later key replaces an earlier one, so `url` names the new database whatever `server` named.
        Ok(database)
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
        self.leave();
    }
}
