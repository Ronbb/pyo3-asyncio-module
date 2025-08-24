use crate::errors::{AsyncioError, Result};
use crate::task::Task;
use once_cell::sync::Lazy;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyTuple};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::runtime::{Handle, Runtime};
use tokio::sync::mpsc;

// Global event loop state
pub static CURRENT_LOOP: Lazy<Arc<Mutex<Option<Py<EventLoop>>>>> =
    Lazy::new(|| Arc::new(Mutex::new(None)));

#[pyclass]
#[derive(Clone)]
pub struct EventLoop {
    runtime: Arc<Runtime>,
    is_running: Arc<AtomicBool>,
    is_closed: Arc<AtomicBool>,
}

#[pymethods]
impl EventLoop {
    #[new]
    pub fn new() -> PyResult<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                    "Failed to create runtime: {}",
                    e
                ))
            })?;

        Ok(EventLoop {
            runtime: Arc::new(runtime),
            is_running: Arc::new(AtomicBool::new(false)),
            is_closed: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Check if the event loop is running
    pub fn is_running(&self) -> bool {
        self.is_running.load(Ordering::Acquire)
    }

    /// Check if the event loop is closed
    pub fn is_closed(&self) -> bool {
        self.is_closed.load(Ordering::Acquire)
    }

    /// Close the event loop
    pub fn close(&self) {
        self.is_closed.store(true, Ordering::Release);
    }

    /// Run a coroutine until complete
    pub fn run_until_complete(&self, py: Python, coro: PyObject) -> PyResult<PyObject> {
        if self.is_running() {
            return Err(AsyncioError::EventLoopAlreadyRunning.into());
        }

        if self.is_closed() {
            return Err(AsyncioError::InvalidState("Event loop is closed".to_string()).into());
        }

        self.is_running.store(true, Ordering::Release);

        let result = {
            let runtime = self.runtime.clone();
            py.allow_threads(move || {
                runtime.block_on(async {
                    // Here we would convert the Python coroutine to a Rust future
                    // For now, we'll simulate this
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    Python::with_gil(|py| -> PyResult<PyObject> { Ok(py.None()) })
                })
            })?
        };

        self.is_running.store(false, Ordering::Release);
        Ok(result)
    }

    /// Create a task from a coroutine
    pub fn create_task(
        &self,
        py: Python,
        coro: PyObject,
        name: Option<String>,
    ) -> PyResult<Py<Task>> {
        if self.is_closed() {
            return Err(AsyncioError::InvalidState("Event loop is closed".to_string()).into());
        }

        let task = Task::new(py, coro, name)?;
        // Here we would schedule the task on the tokio runtime
        Ok(task)
    }

    /// Call a function later
    pub fn call_later(
        &self,
        py: Python,
        delay: f64,
        callback: PyObject,
        args: Option<Vec<PyObject>>,
    ) -> PyResult<PyObject> {
        if self.is_closed() {
            return Err(AsyncioError::InvalidState("Event loop is closed".to_string()).into());
        }

        let runtime = self.runtime.clone();
        let callback = callback.clone_ref(py);
        // args is already Vec<PyObject> now

        py.allow_threads(move || {
            runtime.spawn(async move {
                tokio::time::sleep(std::time::Duration::from_secs_f64(delay)).await;
                // Here we would call the Python callback
                // This requires more complex GIL handling
            });
        });

        Ok(py.None())
    }

    /// Call a function at a specific time
    pub fn call_at(
        &self,
        py: Python,
        when: f64,
        callback: PyObject,
        args: Option<Vec<PyObject>>,
    ) -> PyResult<PyObject> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();

        let delay = when - now;
        if delay > 0.0 {
            self.call_later(py, delay, callback, args)
        } else {
            // Call immediately
            let args_tuple = match args {
                Some(a) => PyTuple::new(py, &a)?,
                None => PyTuple::new(py, &Vec::<PyObject>::new())?,
            };
            callback.call1(py, &args_tuple)?;
            Ok(py.None())
        }
    }

    /// Get the current time as a float
    pub fn time(&self) -> f64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs_f64()
    }

    /// Stop the event loop
    pub fn stop(&self) {
        self.is_running.store(false, Ordering::Release);
    }

    /// Set this as the current event loop
    pub fn set_as_current(&self, py: Python) -> PyResult<()> {
        let mut current = CURRENT_LOOP.lock().unwrap();
        *current = Some(Py::new(py, self.clone())?);
        Ok(())
    }
}

impl EventLoop {
    /// Get the current event loop
    pub fn get_current() -> Option<Py<EventLoop>> {
        if let Some(ref loop_ref) = *CURRENT_LOOP.lock().unwrap() {
            Python::with_gil(|py| Some(loop_ref.clone_ref(py)))
        } else {
            None
        }
    }

    /// Get the tokio runtime handle
    pub fn handle(&self) -> Handle {
        self.runtime.handle().clone()
    }
}
