use pyo3::exceptions::{PyException, PyRuntimeError, PyTimeoutError, PyValueError};
use pyo3::prelude::*;
use pyo3::create_exception;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum AsyncioError {
    #[error("Event loop is not running")]
    EventLoopNotRunning,

    #[error("Event loop is already running")]
    EventLoopAlreadyRunning,

    #[error("Task was cancelled")]
    TaskCancelled,

    #[error("Operation timed out")]
    Timeout,

    #[error("Invalid state: {0}")]
    InvalidState(String),

    #[error("I/O error: {0}")]
    IoError(#[from] std::io::Error),

    #[error("Join error: {0}")]
    JoinError(#[from] tokio::task::JoinError),

    #[error("Runtime error: {0}")]
    Runtime(String),
}

impl From<AsyncioError> for PyErr {
    fn from(err: AsyncioError) -> PyErr {
        match err {
            AsyncioError::EventLoopNotRunning => {
                PyRuntimeError::new_err("No event loop is running")
            }
            AsyncioError::EventLoopAlreadyRunning => {
                PyRuntimeError::new_err("Event loop is already running")
            }
            AsyncioError::TaskCancelled => {
                pyo3::exceptions::PyException::new_err("Task was cancelled")
            }
            AsyncioError::Timeout => PyTimeoutError::new_err("Operation timed out"),
            AsyncioError::InvalidState(msg) => {
                PyValueError::new_err(format!("Invalid state: {}", msg))
            }
            AsyncioError::IoError(io_err) => {
                PyRuntimeError::new_err(format!("I/O error: {}", io_err))
            }
            AsyncioError::JoinError(join_err) => {
                PyRuntimeError::new_err(format!("Join error: {}", join_err))
            }
            AsyncioError::Runtime(msg) => {
                PyRuntimeError::new_err(format!("Runtime error: {}", msg))
            }
        }
    }
}

// Custom Python exceptions
create_exception!(
    pyo3_asyncio_alt,
    CancelledError,
    PyException,
    "Task was cancelled"
);
create_exception!(
    pyo3_asyncio_alt,
    TimeoutError,
    PyException,
    "Operation timed out"
);
create_exception!(
    pyo3_asyncio_alt,
    InvalidStateError,
    PyException,
    "Invalid state"
);

pub type Result<T> = std::result::Result<T, AsyncioError>;
