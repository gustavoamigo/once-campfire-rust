//! A blocking client for synchronous callers, on any thread, inside an async runtime or not.
//!
//! `postgres::Client` blocks on a runtime of its own, which panics on a thread that is already
//! inside one, and Campfire reads on the calling task's thread (`Database::read`). Here each
//! connection runs on a thread of its own, and a caller waits for its request with a plain
//! thread-parking executor, as a rusqlite call blocked the caller's thread on disk I/O.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::Thread;

use crate::{Error, Result};

/// Connects, and keeps the connection running on its own thread until the returned client is
/// dropped.
pub(crate) fn connect(params: &str) -> Result<tokio_postgres::Client> {
    let (sender, receiver) = std::sync::mpsc::channel();
    let params = params.to_owned();
    std::thread::Builder::new()
        .name("campfire-pg-connection".into())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(runtime) => runtime,
                Err(error) => return drop(sender.send(Err(Error::Io(error)))),
            };
            runtime.block_on(async move {
                match tokio_postgres::connect(&params, tokio_postgres::NoTls).await {
                    Ok((client, connection)) => {
                        let _ = sender.send(Ok(client));
                        // Ends once the client is dropped, or the server goes away.
                        if let Err(error) = connection.await {
                            eprintln!("campfire_pg: connection closed: {error}");
                        }
                    }
                    Err(error) => drop(sender.send(Err(Error::Postgres(error)))),
                }
            });
        })
        .map_err(Error::Io)?;
    receiver.recv().map_err(|_| Error::Io(std::io::Error::other("the connection thread exited")))?
}

struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// Runs `future` to completion on this thread.
pub(crate) fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        std::thread::park();
    }
}
