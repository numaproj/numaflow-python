use std::sync::{Arc, Mutex};

use numaflow::session_reduce;
use numaflow::shared::ServerExtras;
use pyo3::call::PyCallArgs;
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use tokio::sync::Notify;
use tokio_stream::StreamExt;

use crate::pyiterables::PyAsyncIterStream;
use crate::pyrs::{combine_errors, format_error};
use crate::session_reduce::{Datum as PyDatum, Message as PyMessage, PyAsyncDatumStream};

/// State that every session of the server shares.
pub(crate) struct Shared {
    /// handle to Python event loop
    event_loop: Arc<Py<PyAny>>,
    /// Zero-argument Python callable that returns the session reducer for one keyed window
    factory: Py<PyAny>,
    errors: Mutex<Vec<PyErr>>,
    /// Notified when a handler fails, so that start() shuts the server down.
    failed: Notify,
}

pub(crate) struct PySessionReduceCreator {
    shared: Arc<Shared>,
}

pub(crate) struct PySessionReduceRunner {
    shared: Arc<Shared>,
    /// The session reducer of this keyed window, made by the factory on first use.
    instance: PyOnceLock<Py<PyAny>>,
}

impl session_reduce::SessionReducerCreator for PySessionReduceCreator {
    type R = PySessionReduceRunner;

    // numaflow calls create() inside its task manager, where a panic is not
    // reported to the client. So the factory runs later, on the first call to
    // the runner, where fail() can report it.
    fn create(&self) -> Self::R {
        PySessionReduceRunner {
            shared: Arc::clone(&self.shared),
            instance: PyOnceLock::new(),
        }
    }
}

fn type_name(obj: &Bound<'_, PyAny>) -> String {
    obj.get_type()
        .name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "<unknown>".to_string())
}

impl PySessionReduceRunner {
    fn fail(&self, error: PyErr) -> ! {
        // numaflow runs the sessions concurrently, so keep every error. start()
        // raises them together, which lets Python format every traceback instead
        // of Rust printing them by hand.
        let message = Python::attach(|py| format_error(py, &error));
        self.shared.errors.lock().unwrap().push(error);

        // numaflow does not shut the server down after a panic in a session, and a
        // panic in accumulator or merge_accumulator does not even reach the client.
        // Ask for the shutdown here so that every handler failure stops the server.
        self.shared.failed.notify_one();

        // The panic makes the client get a gRPC error for a failed session_reduce.
        // Returning a value instead would look like a valid answer from the handler.
        panic!("{message}");
    }

    /// Return the session reducer of this keyed window, and make it on first use.
    ///
    /// merge_accumulator can run before the session_reduce task starts, so every
    /// method goes through here rather than session_reduce alone.
    fn instance(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.instance
            .get_or_try_init(py, || self.shared.factory.call0(py))
            .map(|instance| instance.clone_ref(py))
    }

    /// Call `reducer.<method>(*args)`, await the coroutine, and return its result.
    async fn call<A>(&self, method: &str, args: A) -> Py<PyAny>
    where
        A: for<'py> PyCallArgs<'py> + Send,
    {
        let fut = match Python::attach(|py| -> PyResult<_> {
            let locals =
                pyo3_async_runtimes::TaskLocals::new(self.shared.event_loop.bind(py).clone());
            let coro = self.instance(py)?.bind(py).call_method1(method, args)?;
            let is_awaitable: bool = py
                .import("inspect")?
                .call_method1("isawaitable", (&coro,))?
                .extract()?;
            let not_async = || {
                PyErr::new::<PyTypeError, _>(format!(
                    "session reducer {method} must be an async function (coroutine)"
                ))
            };
            if !is_awaitable {
                return Err(not_async());
            }
            pyo3_async_runtimes::into_future_with_locals(&locals, coro).map_err(|_| not_async())
        }) {
            Ok(fut) => fut,
            Err(error) => self.fail(error),
        };

        match fut.await {
            Ok(result) => result,
            Err(error) => self.fail(error),
        }
    }
}

#[tonic::async_trait]
impl session_reduce::SessionReducer for PySessionReduceRunner {
    async fn session_reduce(
        &self,
        keys: Vec<String>,
        mut input: tokio::sync::mpsc::Receiver<session_reduce::SessionReduceRequest>,
        output: tokio::sync::mpsc::Sender<session_reduce::Message>,
    ) {
        // Create a channel to stream Datum into Python as an async iterator
        let (tx, rx) = tokio::sync::mpsc::channel::<PyDatum>(64);

        // Spawn a task forwarding incoming datums to the Python-facing channel
        let forwarder = tokio::spawn(async move {
            while let Some(req) = input.recv().await {
                if tx.send(req.into()).await.is_err() {
                    break;
                }
            }
            // When input ends, dropping tx closes the channel and that is when
            // the Python async iterable will stop.
        });

        // Call the Python handler:
        // reducer.session_reduce(keys: list[str], datums: AsyncIterator[Datum]) -> AsyncIterator[Message]
        let agen = match Python::attach(|py| -> PyResult<_> {
            let stream = PyAsyncDatumStream::new_with(rx);
            self.instance(py)?
                .call_method1(py, "session_reduce", (keys, stream))
        }) {
            Ok(agen) => agen,
            Err(error) => self.fail(error),
        };

        // Wrap the Python AsyncIterable in a Rust Stream that yields incrementally.
        // Items stay as Py<PyAny> so that a wrong item type gives a clear error below.
        let agen_ref = Python::attach(|py| agen.clone_ref(py));
        let mut stream =
            match PyAsyncIterStream::<Py<PyAny>>::new(agen_ref, self.shared.event_loop.clone()) {
                Ok(stream) => stream,
                Err(_) => {
                    // A coroutine (async def without yield) must be closed, or Python
                    // warns that it was never awaited.
                    Python::attach(|py| {
                        let _ = agen.call_method0(py, "close");
                    });
                    self.fail(PyErr::new::<PyTypeError, _>(
                        "session reducer session_reduce must be an async generator (yield Message)",
                    ))
                }
            };

        // Forward each yielded message immediately to the output sender
        while let Some(item) = stream.next().await {
            let obj = match item {
                Ok(obj) => obj,
                Err(error) => self.fail(error),
            };

            let message: PyMessage = match Python::attach(|py| {
                let obj = obj.bind(py);
                obj.extract().map_err(|_| {
                    PyErr::new::<PyTypeError, _>(format!(
                        "session reducer session_reduce must yield Message, got {}",
                        type_name(obj)
                    ))
                })
            }) {
                Ok(message) => message,
                Err(error) => self.fail(error),
            };

            // The receiver is gone, so the client does not want more messages.
            if output.send(message.into()).await.is_err() {
                break;
            }
        }

        // Ensure forwarder completes
        let _ = forwarder.await;
    }

    async fn accumulator(&self) -> Vec<u8> {
        let result = self.call("accumulator", ()).await;
        match Python::attach(|py| {
            let result = result.bind(py);
            result.extract::<Vec<u8>>().map_err(|_| {
                PyErr::new::<PyTypeError, _>(format!(
                    "session reducer accumulator must return bytes, got {}",
                    type_name(result)
                ))
            })
        }) {
            Ok(accumulator) => accumulator,
            Err(error) => self.fail(error),
        }
    }

    async fn merge_accumulator(&self, accumulator: Vec<u8>) {
        self.call("merge_accumulator", (accumulator,)).await;
    }
}

/// Start the session reduce server by spinning up a dedicated Python asyncio loop and wiring shutdown.
pub(super) async fn start(
    factory: Py<PyAny>,
    sock_file: String,
    info_file: String,
    shutdown_rx: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), pyo3::PyErr> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let py_asyncio_loop_handle = tokio::task::spawn_blocking({
        println!(
            "Starting SessionReduce UDF. socket={}, server_info={}",
            sock_file, info_file
        );
        move || crate::pyrs::run_asyncio(tx)
    });
    let event_loop = rx.await.unwrap();

    let shared = Arc::new(Shared {
        event_loop: event_loop.clone(),
        factory,
        errors: Mutex::new(Vec::new()),
        failed: Notify::new(),
    });

    // Shutdown has two sources: stop() from Python through shutdown_rx, and a
    // handler failure through `failed`.
    let (server_shutdown_tx, server_shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let shutdown_watcher = tokio::spawn({
        let shared = Arc::clone(&shared);
        async move {
            tokio::select! {
                _ = shutdown_rx => {},
                _ = shared.failed.notified() => {},
            }
            let _ = server_shutdown_tx.send(());
        }
    });

    let creator = PySessionReduceCreator {
        shared: Arc::clone(&shared),
    };

    let server = session_reduce::Server::new(creator)
        .with_socket_file(sock_file)
        .with_server_info_file(info_file);

    let result = server
        .start_with_shutdown(server_shutdown_rx)
        .await
        .map_err(|e| pyo3::PyErr::new::<pyo3::exceptions::PyException, _>(e.to_string()));

    shutdown_watcher.abort();

    // Ensure the event loop is stopped even if shutdown came from elsewhere.
    Python::attach(|py| {
        if let Ok(stop_cb) = event_loop.getattr(py, "stop") {
            let _ = event_loop.call_method1(py, "call_soon_threadsafe", (stop_cb,));
        }
    });

    println!("Numaflow SessionReduce has shutdown...");

    // Wait for the blocking asyncio thread to finish.
    let _ = py_asyncio_loop_handle.await;

    let errors = std::mem::take(&mut *shared.errors.lock().unwrap());
    if !errors.is_empty() {
        return Err(Python::attach(|py| combine_errors(py, errors)));
    }

    result
}
