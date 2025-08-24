use crate::errors::{AsyncioError, Result};
use pyo3::prelude::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

static FUTURE_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FutureState {
    Pending,
    Running,
    Done,
    Cancelled,
}

#[pyclass]
#[derive(Clone)]
pub struct Future {
    id: u64,
    state: Arc<Mutex<FutureState>>,
    cancelled: Arc<AtomicBool>,
    result: Arc<Mutex<Option<PyObject>>>,
    exception: Arc<Mutex<Option<PyObject>>>,
    callbacks: Arc<Mutex<Vec<PyObject>>>,
}

#[pymethods]
impl Future {
    #[new]
    pub fn new() -> Self {
        let id = FUTURE_COUNTER.fetch_add(1, Ordering::Relaxed);

        Future {
            id,
            state: Arc::new(Mutex::new(FutureState::Pending)),
            cancelled: Arc::new(AtomicBool::new(false)),
            result: Arc::new(Mutex::new(None)),
            exception: Arc::new(Mutex::new(None)),
            callbacks: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Check if the future is done
    pub fn done(&self) -> bool {
        let state = *self.state.lock().unwrap();
        matches!(state, FutureState::Done | FutureState::Cancelled)
    }

    /// Check if the future was cancelled
    pub fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Check if the future is running
    pub fn running(&self) -> bool {
        let state = *self.state.lock().unwrap();
        matches!(state, FutureState::Running)
    }

    /// Cancel the future
    pub fn cancel(&self, py: Python, msg: Option<String>) -> bool {
        if self.done() {
            return false;
        }

        self.cancelled.store(true, Ordering::Release);
        *self.state.lock().unwrap() = FutureState::Cancelled;

        // Set the cancellation exception
        let exc = if let Some(msg) = msg {
            pyo3::exceptions::PyRuntimeError::new_err(msg)
        } else {
            pyo3::exceptions::PyRuntimeError::new_err("Future was cancelled")
        };
        *self.exception.lock().unwrap() = Some(exc.value(py).clone().into());

        // Call all done callbacks
        self.call_callbacks(py);

        true
    }

    /// Get the future result
    pub fn result(&self, py: Python) -> PyResult<PyObject> {
        if !self.done() {
            return Err(AsyncioError::InvalidState("Future is not done".to_string()).into());
        }

        if self.cancelled() {
            let exc = if let Some(ref exc) = *self.exception.lock().unwrap() {
                exc.clone_ref(py)
            } else {
                pyo3::exceptions::PyRuntimeError::new_err("Future was cancelled").value(py).clone().into()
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

    /// Get the future exception
    pub fn exception(&self, py: Python) -> PyResult<Option<PyObject>> {
        if !self.done() {
            return Err(AsyncioError::InvalidState("Future is not done".to_string()).into());
        }

        Ok(if let Some(ref exc) = *self.exception.lock().unwrap() {
            Some(exc.clone_ref(py))
        } else {
            None
        })
    }

    /// Set the result of the future
    pub fn set_result(&self, py: Python, result: PyObject) -> PyResult<()> {
        if self.done() {
            return Err(AsyncioError::InvalidState("Future is already done".to_string()).into());
        }

        *self.result.lock().unwrap() = Some(result);
        *self.state.lock().unwrap() = FutureState::Done;

        self.call_callbacks(py);
        Ok(())
    }

    /// Set the exception of the future
    pub fn set_exception(&self, py: Python, exception: PyObject) -> PyResult<()> {
        if self.done() {
            return Err(AsyncioError::InvalidState("Future is already done".to_string()).into());
        }

        *self.exception.lock().unwrap() = Some(exception);
        *self.state.lock().unwrap() = FutureState::Done;

        self.call_callbacks(py);
        Ok(())
    }

    /// Add a done callback
    pub fn add_done_callback(
        &self,
        py: Python,
        callback: PyObject,
        context: Option<PyObject>,
    ) -> PyResult<()> {
        if self.done() {
            // Call immediately if already done
            callback.call1(py, (self.clone().into_py(py),))?;
        } else {
            self.callbacks.lock().unwrap().push(callback);
        }
        Ok(())
    }

    /// Remove a done callback
    pub fn remove_done_callback(&self, callback: PyObject) -> usize {
        let mut callbacks = self.callbacks.lock().unwrap();
        let original_len = callbacks.len();

        // This is a simplified implementation - in reality we'd need to compare Python objects properly
        callbacks.retain(|cb| !cb.is(&callback));

        original_len - callbacks.len()
    }

    /// Get the future state as a string
    pub fn get_state(&self) -> String {
        let state = *self.state.lock().unwrap();
        match state {
            FutureState::Pending => "PENDING".to_string(),
            FutureState::Running => "RUNNING".to_string(),
            FutureState::Done => "DONE".to_string(),
            FutureState::Cancelled => "CANCELLED".to_string(),
        }
    }

    fn __repr__(&self) -> String {
        let state = self.get_state();
        format!("<Future state={} id={}>", state, self.id)
    }

    fn __str__(&self) -> String {
        self.__repr__()
    }

    // Awaitable protocol
    fn __await__(&self, py: Python) -> PyResult<PyObject> {
        // This should return an iterator that yields until the future is done
        // For now, we'll return a simple implementation
        Ok(Py::new(py, self.clone())?.into())
    }

    fn __iter__(&self, py: Python) -> PyResult<PyObject> {
        Ok(Py::new(py, self.clone())?.into())
    }

    fn __next__(&self, py: Python) -> PyResult<PyObject> {
        if self.done() {
            // StopIteration with result
            let result = self.result(py)?;
            Err(pyo3::exceptions::PyStopIteration::new_err(result))
        } else {
            // Yield None to continue waiting
            Ok(py.None())
        }
    }
}

impl Future {
    pub fn set_running(&self) {
        *self.state.lock().unwrap() = FutureState::Running;
    }

    fn call_callbacks(&self, py: Python) {
        let callbacks = std::mem::take(&mut *self.callbacks.lock().unwrap());
        for callback in callbacks {
            // In a real implementation, we'd handle errors more gracefully
            let _ = callback.call1(py, (Py::new(py, self.clone()).unwrap(),));
        }
    }
}

// Future 转换为 Python 对象的辅助方法
impl Future {
    pub fn into_py(self, py: Python<'_>) -> PyObject {
        Py::new(py, self).unwrap().into()
    }
}
