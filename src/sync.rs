use pyo3::prelude::*;
use std::sync::Arc;
use tokio::sync::{Mutex as TokioMutex, Semaphore as TokioSemaphore, Notify};
use tokio::sync::{RwLock, OwnedMutexGuard, OwnedSemaphorePermit};
use crate::errors::{AsyncioError, Result};

// Lock (Mutex)
#[pyclass]
#[derive(Clone)]
pub struct Lock {
    inner: Arc<TokioMutex<()>>,
    locked: Arc<std::sync::atomic::AtomicBool>,
}

#[pymethods]
impl Lock {
    #[new]
    pub fn new() -> Self {
        Lock {
            inner: Arc::new(TokioMutex::new(())),
            locked: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Check if the lock is currently held
    pub fn locked(&self) -> bool {
        self.locked.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Acquire the lock (async)
    pub fn acquire(&self, py: Python) -> PyResult<PyObject> {
        // For now, return a future-like object that represents the async operation
        // In a real implementation, this would integrate with the event loop
        use crate::future::Future;
        let future = Future::new();
        
        // Simulate async acquisition
        let lock = self.inner.clone();
        let locked_flag = self.locked.clone();
        let future_ref = future.clone();
        
        tokio::spawn(async move {
            let _guard = lock.lock().await;
            locked_flag.store(true, std::sync::atomic::Ordering::Release);
            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, py.None());
            });
        });
        
        Ok(future.into_py(py))
    }

    /// Release the lock
    pub fn release(&self) -> PyResult<()> {
        self.locked.store(false, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// Context manager enter
    fn __enter__(&self, py: Python) -> PyResult<PyObject> {
        self.acquire(py)
    }

    /// Context manager exit
    fn __exit__(&self, py: Python, _exc_type: PyObject, _exc_value: PyObject, _traceback: PyObject) -> PyResult<()> {
        self.release()
    }
}

// Semaphore
#[pyclass]
#[derive(Clone)]
pub struct Semaphore {
    inner: Arc<TokioSemaphore>,
}

#[pymethods]
impl Semaphore {
    #[new]
    pub fn new(value: usize) -> PyResult<Self> {
        if value == 0 {
            return Err(AsyncioError::InvalidState("Semaphore initial value must be > 0".to_string()).into());
        }
        
        Ok(Semaphore {
            inner: Arc::new(TokioSemaphore::new(value)),
        })
    }

    /// Acquire a permit from the semaphore
    pub fn acquire(&self, py: Python) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();
        
        let semaphore = self.inner.clone();
        let future_ref = future.clone();
        
        tokio::spawn(async move {
            let _permit = semaphore.acquire().await.unwrap();
            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, py.None());
            });
        });
        
        Ok(future.into_py(py))
    }

    /// Release a permit back to the semaphore
    pub fn release(&self) -> PyResult<()> {
        self.inner.add_permits(1);
        Ok(())
    }

    /// Get the current number of available permits
    pub fn available(&self) -> usize {
        self.inner.available_permits()
    }

    /// Check if the semaphore would block on acquire
    pub fn locked(&self) -> bool {
        self.inner.available_permits() == 0
    }

    /// Context manager enter
    fn __enter__(&self, py: Python) -> PyResult<PyObject> {
        self.acquire(py)
    }

    /// Context manager exit
    fn __exit__(&self, py: Python, _exc_type: PyObject, _exc_value: PyObject, _traceback: PyObject) -> PyResult<()> {
        self.release()
    }
}

// Event
#[pyclass]
#[derive(Clone)]
pub struct Event {
    notify: Arc<Notify>,
    is_set: Arc<std::sync::atomic::AtomicBool>,
}

#[pymethods]
impl Event {
    #[new]
    pub fn new() -> Self {
        Event {
            notify: Arc::new(Notify::new()),
            is_set: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Check if the event is set
    pub fn is_set(&self) -> bool {
        self.is_set.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Set the event
    pub fn set(&self) {
        self.is_set.store(true, std::sync::atomic::Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Clear the event
    pub fn clear(&self) {
        self.is_set.store(false, std::sync::atomic::Ordering::Release);
    }

    /// Wait for the event to be set
    pub fn wait(&self, py: Python) -> PyResult<PyObject> {
        if self.is_set() {
            return Ok(py.None());
        }

        use crate::future::Future;
        let future = Future::new();
        
        let notify = self.notify.clone();
        let is_set = self.is_set.clone();
        let future_ref = future.clone();
        
        tokio::spawn(async move {
            while !is_set.load(std::sync::atomic::Ordering::Acquire) {
                notify.notified().await;
            }
            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, py.None());
            });
        });
        
        Ok(future.into_py(py))
    }
}

// Condition
#[pyclass]
pub struct Condition {
    lock: Option<Py<Lock>>,
    notify: Arc<Notify>,
    waiters: Arc<std::sync::atomic::AtomicUsize>,
}

#[pymethods]
impl Condition {
    #[new]
    pub fn new(py: Python, lock: Option<Py<Lock>>) -> PyResult<Self> {
        let actual_lock = match lock {
            Some(l) => Some(l),
            None => Some(Py::new(py, Lock::new())?),
        };

        Ok(Condition {
            lock: actual_lock,
            notify: Arc::new(Notify::new()),
            waiters: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        })
    }

    /// Get the underlying lock
    pub fn get_lock(&self, py: Python) -> Option<Py<Lock>> {
        if let Some(ref lock) = self.lock {
            Some(lock.clone_ref(py))
        } else {
            None
        }
    }

    /// Acquire the underlying lock
    pub fn acquire(&self, py: Python) -> PyResult<PyObject> {
        if let Some(ref lock) = self.lock {
            lock.borrow(py).acquire(py)
        } else {
            Err(AsyncioError::InvalidState("No lock available".to_string()).into())
        }
    }

    /// Release the underlying lock
    pub fn release(&self, py: Python) -> PyResult<()> {
        if let Some(ref lock) = self.lock {
            lock.borrow(py).release()
        } else {
            Err(AsyncioError::InvalidState("No lock available".to_string()).into())
        }
    }

    /// Check if the underlying lock is held
    pub fn locked(&self, py: Python) -> bool {
        if let Some(ref lock) = self.lock {
            lock.borrow(py).locked()
        } else {
            false
        }
    }

    /// Wait for notification
    pub fn wait(&self, py: Python) -> PyResult<PyObject> {
        if !self.locked(py) {
            return Err(AsyncioError::InvalidState("Condition must be acquired before waiting".to_string()).into());
        }

        use crate::future::Future;
        let future = Future::new();
        
        let notify = self.notify.clone();
        let waiters = self.waiters.clone();
        let future_ref = future.clone();
        
        // Release lock, wait, then reacquire
        self.release(py)?;
        waiters.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        
        tokio::spawn(async move {
            notify.notified().await;
            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, py.None());
            });
        });
        
        waiters.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        self.acquire(py)?;
        
        Ok(future.into_py(py))
    }

    /// Wait for a condition with a timeout
    pub fn wait_for(&self, py: Python, predicate: PyObject, timeout: Option<f64>) -> PyResult<PyObject> {
        // This is a simplified implementation
        // In practice, this would involve more complex async coordination
        if let Some(timeout_secs) = timeout {
            let duration = std::time::Duration::from_secs_f64(timeout_secs);
            // Implementation would use tokio::time::timeout
        }
        
        // Check predicate and wait if necessary
        let result = predicate.call0(py)?;
        if result.is_truthy(py)? {
            Ok(py.None())
        } else {
            self.wait(py)?;
            Ok(py.None())
        }
    }

    /// Notify one waiter
    pub fn notify(&self, n: Option<usize>) {
        let count = n.unwrap_or(1);
        for _ in 0..count {
            self.notify.notify_one();
        }
    }

    /// Notify all waiters
    pub fn notify_all(&self) {
        self.notify.notify_waiters();
    }

    /// Context manager enter
    fn __enter__(&self, py: Python) -> PyResult<PyObject> {
        self.acquire(py)
    }

    /// Context manager exit
    fn __exit__(&self, py: Python, _exc_type: PyObject, _exc_value: PyObject, _traceback: PyObject) -> PyResult<()> {
        self.release(py)
    }
}
