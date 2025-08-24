use pyo3::prelude::*;
use pyo3::types::PyTuple;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Call a callback function after a specified delay
#[pyfunction]
pub fn call_later(
    py: Python,
    delay: f64,
    callback: PyObject,
    args: Option<Vec<PyObject>>,
) -> PyResult<PyObject> {
    let callback = callback.clone_ref(py);

    py.allow_threads(move || {
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs_f64(delay)).await;

            Python::with_gil(|py| {
                let args_tuple = match args {
                    Some(a) => PyTuple::new(py, &a).unwrap(),
                    None => PyTuple::new(py, &Vec::<PyObject>::new()).unwrap(),
                };
                let _ = callback.call1(py, &args_tuple);
            });
        });
    });

    Ok(py.None())
}

/// Call a callback function at a specific time
#[pyfunction]
pub fn call_at(
    py: Python,
    when: f64,
    callback: PyObject,
    args: Option<Vec<PyObject>>,
) -> PyResult<PyObject> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();

    let delay = when - now;
    if delay > 0.0 {
        call_later(py, delay, callback, args)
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

/// Get the current time as a float timestamp
#[pyfunction]
pub fn time() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

/// Sleep for a specified number of seconds
#[pyfunction]
pub fn sleep(py: Python, delay: f64) -> PyResult<PyObject> {
    use crate::future::Future;
    let future = Future::new();

    let future_ref = future.clone();

    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs_f64(delay)).await;

        Python::with_gil(|py| {
            let _ = future_ref.set_result(py, py.None());
        });
    });

    Ok(future.into_py(py))
}
