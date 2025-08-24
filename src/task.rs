use crate::errors::{AsyncioError, Result};
use pyo3::prelude::*;
// use pyo3::pycell::PyCell; // Not available in PyO3 0.25
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::task::JoinHandle;

static TASK_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TaskState {
    Pending,
    Running,
    Done,
    Cancelled,
}

#[pyclass]
pub struct Task {
    id: u64,
    name: Option<String>,
    state: Arc<Mutex<TaskState>>,
    cancelled: Arc<AtomicBool>,
    result: Arc<Mutex<Option<PyObject>>>,
    exception: Arc<Mutex<Option<PyObject>>>,
    coro: PyObject,
    join_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
}

#[pymethods]
impl Task {
    /// Check if the task is done (finished, cancelled, or failed)
    pub fn done(&self) -> bool {
        let state = *self.state.lock().unwrap();
        matches!(state, TaskState::Done | TaskState::Cancelled)
    }

    /// Check if the task was cancelled
    pub fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Cancel the task
    pub fn cancel(&self, py: Python, msg: Option<String>) -> bool {
        if self.done() {
            return false;
        }

        self.cancelled.store(true, Ordering::Release);
        *self.state.lock().unwrap() = TaskState::Cancelled;

        // Cancel the tokio task if it exists
        if let Some(handle) = self.join_handle.lock().unwrap().as_ref() {
            handle.abort();
        }

        // Set the cancellation exception
        let exc = if let Some(msg) = msg {
            pyo3::exceptions::PyRuntimeError::new_err(msg)
        } else {
            pyo3::exceptions::PyRuntimeError::new_err("Task was cancelled")
        };
        *self.exception.lock().unwrap() = Some(exc.value(py).clone().into());

        true
    }

    /// Get the task result (blocks if not done)
    pub fn result(&self, py: Python) -> PyResult<PyObject> {
        if !self.done() {
            return Err(AsyncioError::InvalidState("Task is not done".to_string()).into());
        }

        if self.cancelled() {
            let exc = if let Some(ref exc) = *self.exception.lock().unwrap() {
                exc.clone_ref(py)
            } else {
                pyo3::exceptions::PyRuntimeError::new_err("Task was cancelled")
                    .value(py)
                    .clone()
                    .into()
            };
            return Err(PyErr::from_value(exc.bind(py).clone()));
        }

        if let Some(ref exc) = *self.exception.lock().unwrap() {
            return Err(PyErr::from_value(exc.bind(py).clone()));
        }

        Ok(if let Some(ref result) = *self.result.lock().unwrap() {
            result.clone_ref(py)
        } else {
            py.None()
        })
    }

    /// Get the task exception (if any)
    pub fn exception(&self, py: Python) -> PyResult<Option<PyObject>> {
        if !self.done() {
            return Err(AsyncioError::InvalidState("Task is not done".to_string()).into());
        }

        Ok(if let Some(ref exc) = *self.exception.lock().unwrap() {
            Some(exc.clone_ref(py))
        } else {
            None
        })
    }

    /// Get the task name
    pub fn get_name(&self) -> Option<String> {
        self.name.clone()
    }

    /// Set the task name
    pub fn set_name(&mut self, name: String) {
        self.name = Some(name);
    }

    /// Get the task ID
    pub fn get_id(&self) -> u64 {
        self.id
    }

    /// Get the task state as a string
    pub fn get_state(&self) -> String {
        let state = *self.state.lock().unwrap();
        match state {
            TaskState::Pending => "PENDING".to_string(),
            TaskState::Running => "RUNNING".to_string(),
            TaskState::Done => "DONE".to_string(),
            TaskState::Cancelled => "CANCELLED".to_string(),
        }
    }

    /// Add a done callback
    pub fn add_done_callback(
        &self,
        py: Python,
        callback: PyObject,
        context: Option<PyObject>,
    ) -> PyResult<()> {
        // For now, we'll store callbacks and call them when the task is done
        // This requires more complex implementation for proper asyncio compatibility
        if self.done() {
            // Call immediately if already done
            // For simplicity, we'll just call the callback without task argument
            callback.call0(py)?;
        }
        Ok(())
    }

    /// Remove a done callback
    pub fn remove_done_callback(&self, callback: PyObject) -> usize {
        // Implementation would store callbacks and remove them
        0
    }

    fn __repr__(&self) -> String {
        let state = self.get_state();
        let name = self.name.as_deref().unwrap_or("Task");
        format!("<Task {} state={} id={}>", name, state, self.id)
    }

    fn __str__(&self) -> String {
        self.__repr__()
    }
}

impl Task {
    pub fn new(py: Python, coro: PyObject, name: Option<String>) -> PyResult<Py<Self>> {
        let id = TASK_COUNTER.fetch_add(1, Ordering::Relaxed);

        let task = Task {
            id,
            name,
            state: Arc::new(Mutex::new(TaskState::Pending)),
            cancelled: Arc::new(AtomicBool::new(false)),
            result: Arc::new(Mutex::new(None)),
            exception: Arc::new(Mutex::new(None)),
            coro,
            join_handle: Arc::new(Mutex::new(None)),
        };

        Ok(Py::new(py, task)?)
    }

    pub fn set_result(&self, result: PyObject) {
        *self.result.lock().unwrap() = Some(result);
        *self.state.lock().unwrap() = TaskState::Done;
    }

    pub fn set_exception(&self, exception: PyObject) {
        *self.exception.lock().unwrap() = Some(exception);
        *self.state.lock().unwrap() = TaskState::Done;
    }

    pub fn set_running(&self) {
        *self.state.lock().unwrap() = TaskState::Running;
    }

    pub fn set_join_handle(&self, handle: JoinHandle<()>) {
        *self.join_handle.lock().unwrap() = Some(handle);
    }
}
