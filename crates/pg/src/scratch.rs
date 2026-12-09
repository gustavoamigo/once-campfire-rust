//! Throwaway databases for tests, which SQLite gave as `:memory:` or a file in a temporary
//! directory.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};

use crate::{Connection, Error, Result};

fn io_error(error: std::io::Error) -> Error {
    Error::Io(error)
}

/// Where scratch databases are created: a libpq-style connection string naming a role that may
/// `CREATE DATABASE`.
pub const URL_VARIABLE: &str = "CAMPFIRE_TEST_DATABASE_URL";
const DEFAULT_URL: &str = "host=127.0.0.1 user=postgres dbname=postgres";
/// When set, the path of ByteCaskDB's `sql_layer_server`: each scratch database is then a server
/// of its own over a temporary directory, since that server serves one database and has no
/// `CREATE DATABASE`. `URL_VARIABLE` is not used.
pub const SQL_LAYER_SERVER_VARIABLE: &str = "CAMPFIRE_TEST_SQL_LAYER_SERVER";

/// A `sql_layer_server` serving one scratch database, stopped and its directory removed on drop.
#[derive(Debug)]
struct LayerServer {
    child: std::process::Child,
    dir: std::path::PathBuf,
}

/// An empty database of its own, dropped (with any connections still open to it) when this is.
#[derive(Debug)]
pub struct ScratchDatabase {
    name: String,
    server: String,
    url: String,
    alone: bool,
    layer: Option<LayerServer>,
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
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.subsec_nanos());
        let name = format!("campfire_test_{}_{}_{nanos}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
        if let Ok(binary) = std::env::var(SQL_LAYER_SERVER_VARIABLE) {
            return Self::start_layer(&binary, name, alone);
        }
        let server = std::env::var(URL_VARIABLE).unwrap_or_else(|_| DEFAULT_URL.to_owned());
        let url = format!("{server} dbname={name}");
        // Built before the database, so that a failure below still leaves the gate.
        let database = Self { name, server, url, alone, layer: None };
        let admin = Connection::connect(&database.server)?;
        admin.execute_batch(&format!(r#"CREATE DATABASE "{}" TEMPLATE template0 ENCODING 'UTF8'"#, database.name))?;
        // A later key replaces an earlier one, so `url` names the new database whatever `server` named.
        Ok(database)
    }

    fn start_layer(binary: &str, name: String, alone: bool) -> Result<Self> {
        let dir = std::env::temp_dir().join(&name);
        // A free port is the kernel's pick for a listener closed right away, so another test's
        // server can take it first. Then this server exits for want of the port, and the wait
        // below would find the other one listening: a server that exited is started again.
        for _ in 0..10 {
            let port = std::net::TcpListener::bind("127.0.0.1:0").and_then(|l| l.local_addr()).map_err(io_error)?.port();
            let mut child = std::process::Command::new(binary)
                .arg("--dir")
                .arg(&dir)
                .args(["--listen", &format!("127.0.0.1:{port}"), "--database", &name])
                .stdout(std::process::Stdio::null())
                .spawn()
                .map_err(io_error)?;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            let listening = loop {
                if child.try_wait().map_err(io_error)?.is_some() {
                    break false;
                }
                if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                    // Listening, unless that was another server and this one is exiting.
                    std::thread::sleep(std::time::Duration::from_millis(50));
                    break child.try_wait().map_err(io_error)?.is_none();
                }
                if std::time::Instant::now() > deadline {
                    let _ = child.kill();
                    return Err(io_error(std::io::Error::other(format!("{binary} did not listen on port {port}"))));
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            };
            if listening {
                let url = format!("host=127.0.0.1 port={port} user=campfire dbname={name}");
                return Ok(Self { name, server: String::new(), url, alone, layer: Some(LayerServer { child, dir }) });
            }
            let _ = child.wait();
            let _ = std::fs::remove_dir_all(&dir);
        }
        Err(io_error(std::io::Error::other(format!("{binary} exited before it listened, ten times"))))
    }

    pub fn url(&self) -> &str {
        &self.url
    }
}

impl Drop for ScratchDatabase {
    fn drop(&mut self) {
        if let Some(layer) = &mut self.layer {
            let _ = layer.child.kill();
            let _ = layer.child.wait();
            let _ = std::fs::remove_dir_all(&layer.dir);
            self.leave();
            return;
        }
        let dropped = Connection::connect(&self.server)
            .and_then(|admin| admin.execute_batch(&format!(r#"DROP DATABASE IF EXISTS "{}" WITH (FORCE)"#, self.name)));
        if let Err(error) = dropped {
            eprintln!("could not drop scratch database {}: {error}", self.name);
        }
        self.leave();
    }
}
