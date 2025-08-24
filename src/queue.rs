use crate::errors::{AsyncioError, Result};
use pyo3::prelude::*;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};

// Base Queue
#[pyclass]
#[derive(Clone)]
pub struct Queue {
    queue: Arc<Mutex<VecDeque<PyObject>>>,
    not_empty: Arc<Notify>,
    not_full: Arc<Notify>,
    maxsize: Option<usize>,
}

#[pymethods]
impl Queue {
    #[new]
    pub fn new(maxsize: Option<usize>) -> Self {
        Queue {
            queue: Arc::new(Mutex::new(VecDeque::new())),
            not_empty: Arc::new(Notify::new()),
            not_full: Arc::new(Notify::new()),
            maxsize,
        }
    }

    /// Check if the queue is empty
    pub fn empty(&self, py: Python) -> PyResult<bool> {
        let queue = py.allow_threads(|| {
            tokio::runtime::Handle::current().block_on(async { self.queue.lock().await })
        });
        Ok(queue.is_empty())
    }

    /// Check if the queue is full
    pub fn full(&self, py: Python) -> PyResult<bool> {
        if let Some(maxsize) = self.maxsize {
            let queue = py.allow_threads(|| {
                tokio::runtime::Handle::current().block_on(async { self.queue.lock().await })
            });
            Ok(queue.len() >= maxsize)
        } else {
            Ok(false)
        }
    }

    /// Get the current size of the queue
    pub fn qsize(&self, py: Python) -> PyResult<usize> {
        let queue = py.allow_threads(|| {
            tokio::runtime::Handle::current().block_on(async { self.queue.lock().await })
        });
        Ok(queue.len())
    }

    /// Get the maximum size of the queue
    pub fn maxsize(&self) -> Option<usize> {
        self.maxsize
    }

    /// Put an item into the queue (async)
    pub fn put(&self, py: Python, item: PyObject) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let queue = self.queue.clone();
        let not_empty = self.not_empty.clone();
        let not_full = self.not_full.clone();
        let maxsize = self.maxsize;
        let future_ref = future.clone();

        tokio::spawn(async move {
            loop {
                {
                    let mut q = queue.lock().await;
                    if maxsize.is_none() || q.len() < maxsize.unwrap() {
                        q.push_back(item);
                        not_empty.notify_one();
                        break;
                    }
                }
                // Wait for space to become available
                not_full.notified().await;
            }

            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, py.None());
            });
        });

        Ok(future.into_py(py))
    }

    /// Put an item into the queue without blocking
    pub fn put_nowait(&self, py: Python, item: PyObject) -> PyResult<()> {
        let queue = py.allow_threads(|| {
            tokio::runtime::Handle::current().block_on(async { self.queue.lock().await })
        });

        if let Some(maxsize) = self.maxsize {
            if queue.len() >= maxsize {
                return Err(AsyncioError::InvalidState("Queue is full".to_string()).into());
            }
        }

        // This is not ideal - we should use try_lock, but this is a simplified implementation
        drop(queue);

        py.allow_threads(|| {
            tokio::runtime::Handle::current().block_on(async {
                let mut q = self.queue.lock().await;
                q.push_back(item);
                self.not_empty.notify_one();
            })
        });

        Ok(())
    }

    /// Get an item from the queue (async)
    pub fn get(&self, py: Python) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let queue = self.queue.clone();
        let not_empty = self.not_empty.clone();
        let not_full = self.not_full.clone();
        let future_ref = future.clone();

        tokio::spawn(async move {
            let item = loop {
                {
                    let mut q = queue.lock().await;
                    if let Some(item) = q.pop_front() {
                        not_full.notify_one();
                        break item;
                    }
                }
                // Wait for item to become available
                not_empty.notified().await;
            };

            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, item);
            });
        });

        Ok(future.into_py(py))
    }

    /// Get an item from the queue without blocking
    pub fn get_nowait(&self, py: Python) -> PyResult<PyObject> {
        let mut queue = py.allow_threads(|| {
            tokio::runtime::Handle::current().block_on(async { self.queue.lock().await })
        });

        if let Some(item) = queue.pop_front() {
            self.not_full.notify_one();
            Ok(item)
        } else {
            Err(AsyncioError::InvalidState("Queue is empty".to_string()).into())
        }
    }

    /// Mark a task as done
    pub fn task_done(&self) -> PyResult<()> {
        // In a real implementation, this would track unfinished tasks
        Ok(())
    }

    /// Wait until all tasks are done
    pub fn join(&self, py: Python) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        // Simplified implementation - immediately complete
        Python::with_gil(|py| {
            let _ = future.set_result(py, py.None());
        });

        Ok(future.into_py(py))
    }
}

// LIFO Queue (Stack)
#[pyclass]
#[derive(Clone)]
pub struct LifoQueue {
    queue: Arc<Mutex<Vec<PyObject>>>,
    not_empty: Arc<Notify>,
    not_full: Arc<Notify>,
    maxsize: Option<usize>,
}

#[pymethods]
impl LifoQueue {
    #[new]
    pub fn new(maxsize: Option<usize>) -> Self {
        LifoQueue {
            queue: Arc::new(Mutex::new(Vec::new())),
            not_empty: Arc::new(Notify::new()),
            not_full: Arc::new(Notify::new()),
            maxsize,
        }
    }

    /// Check if the queue is empty
    pub fn empty(&self, py: Python) -> PyResult<bool> {
        let queue = py.allow_threads(|| {
            tokio::runtime::Handle::current().block_on(async { self.queue.lock().await })
        });
        Ok(queue.is_empty())
    }

    /// Check if the queue is full
    pub fn full(&self, py: Python) -> PyResult<bool> {
        if let Some(maxsize) = self.maxsize {
            let queue = py.allow_threads(|| {
                tokio::runtime::Handle::current().block_on(async { self.queue.lock().await })
            });
            Ok(queue.len() >= maxsize)
        } else {
            Ok(false)
        }
    }

    /// Get the current size of the queue
    pub fn qsize(&self, py: Python) -> PyResult<usize> {
        let queue = py.allow_threads(|| {
            tokio::runtime::Handle::current().block_on(async { self.queue.lock().await })
        });
        Ok(queue.len())
    }

    /// Put an item into the queue (async)
    pub fn put(&self, py: Python, item: PyObject) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let queue = self.queue.clone();
        let not_empty = self.not_empty.clone();
        let not_full = self.not_full.clone();
        let maxsize = self.maxsize;
        let future_ref = future.clone();

        tokio::spawn(async move {
            loop {
                {
                    let mut q = queue.lock().await;
                    if maxsize.is_none() || q.len() < maxsize.unwrap() {
                        q.push(item); // LIFO: push to end
                        not_empty.notify_one();
                        break;
                    }
                }
                not_full.notified().await;
            }

            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, py.None());
            });
        });

        Ok(future.into_py(py))
    }

    /// Get an item from the queue (async)
    pub fn get(&self, py: Python) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let queue = self.queue.clone();
        let not_empty = self.not_empty.clone();
        let not_full = self.not_full.clone();
        let future_ref = future.clone();

        tokio::spawn(async move {
            let item = loop {
                {
                    let mut q = queue.lock().await;
                    if let Some(item) = q.pop() {
                        // LIFO: pop from end
                        not_full.notify_one();
                        break item;
                    }
                }
                not_empty.notified().await;
            };

            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, item);
            });
        });

        Ok(future.into_py(py))
    }

    /// Put an item into the queue without blocking
    pub fn put_nowait(&self, py: Python, item: PyObject) -> PyResult<()> {
        py.allow_threads(|| {
            tokio::runtime::Handle::current().block_on(async {
                let mut q = self.queue.lock().await;
                if let Some(maxsize) = self.maxsize {
                    if q.len() >= maxsize {
                        return Err(AsyncioError::InvalidState("Queue is full".to_string()));
                    }
                }
                q.push(item);
                self.not_empty.notify_one();
                Ok(())
            })
        })
        .map_err(|e: AsyncioError| e.into())
    }

    /// Get an item from the queue without blocking
    pub fn get_nowait(&self, py: Python) -> PyResult<PyObject> {
        py.allow_threads(|| {
            tokio::runtime::Handle::current().block_on(async {
                let mut q = self.queue.lock().await;
                if let Some(item) = q.pop() {
                    self.not_full.notify_one();
                    Ok(item)
                } else {
                    Err(AsyncioError::InvalidState("Queue is empty".to_string()))
                }
            })
        })
        .map_err(|e: AsyncioError| e.into())
    }
}

// Priority Queue
struct PriorityItem {
    priority: i32,
    item: PyObject,
}

impl std::cmp::Ord for PriorityItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.priority.cmp(&other.priority)
    }
}

impl std::cmp::PartialOrd for PriorityItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl std::cmp::PartialEq for PriorityItem {
    fn eq(&self, other: &Self) -> bool {
        self.priority == other.priority
    }
}

impl std::cmp::Eq for PriorityItem {}

#[pyclass]
#[derive(Clone)]
pub struct PriorityQueue {
    queue: Arc<Mutex<BinaryHeap<Reverse<PriorityItem>>>>,
    not_empty: Arc<Notify>,
    not_full: Arc<Notify>,
    maxsize: Option<usize>,
}

#[pymethods]
impl PriorityQueue {
    #[new]
    pub fn new(maxsize: Option<usize>) -> Self {
        PriorityQueue {
            queue: Arc::new(Mutex::new(BinaryHeap::new())),
            not_empty: Arc::new(Notify::new()),
            not_full: Arc::new(Notify::new()),
            maxsize,
        }
    }

    /// Put an item with priority into the queue
    pub fn put(&self, py: Python, priority: i32, item: PyObject) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let queue = self.queue.clone();
        let not_empty = self.not_empty.clone();
        let not_full = self.not_full.clone();
        let maxsize = self.maxsize;
        let future_ref = future.clone();

        let priority_item = PriorityItem { priority, item };

        tokio::spawn(async move {
            loop {
                {
                    let mut q = queue.lock().await;
                    if maxsize.is_none() || q.len() < maxsize.unwrap() {
                        q.push(Reverse(priority_item));
                        not_empty.notify_one();
                        break;
                    }
                }
                not_full.notified().await;
            }

            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, py.None());
            });
        });

        Ok(future.into_py(py))
    }

    /// Get the highest priority item from the queue
    pub fn get(&self, py: Python) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let queue = self.queue.clone();
        let not_empty = self.not_empty.clone();
        let not_full = self.not_full.clone();
        let future_ref = future.clone();

        tokio::spawn(async move {
            let item = loop {
                {
                    let mut q = queue.lock().await;
                    if let Some(Reverse(priority_item)) = q.pop() {
                        not_full.notify_one();
                        break priority_item.item;
                    }
                }
                not_empty.notified().await;
            };

            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, item);
            });
        });

        Ok(future.into_py(py))
    }

    /// Check if the queue is empty
    pub fn empty(&self, py: Python) -> PyResult<bool> {
        let queue = py.allow_threads(|| {
            tokio::runtime::Handle::current().block_on(async { self.queue.lock().await })
        });
        Ok(queue.is_empty())
    }

    /// Get the current size of the queue
    pub fn qsize(&self, py: Python) -> PyResult<usize> {
        let queue = py.allow_threads(|| {
            tokio::runtime::Handle::current().block_on(async { self.queue.lock().await })
        });
        Ok(queue.len())
    }
}
