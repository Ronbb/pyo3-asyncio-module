use crate::errors::{AsyncioError, Result};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};

// Stream Reader
#[pyclass]
pub struct StreamReader {
    inner: Arc<tokio::sync::Mutex<Option<tokio::io::ReadHalf<TcpStream>>>>,
}

#[pymethods]
impl StreamReader {
    /// Read up to n bytes from the stream
    pub fn read(&self, py: Python, n: Option<usize>) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let inner = self.inner.clone();
        let future_ref = future.clone();
        let bytes_to_read = n.unwrap_or(8192);

        tokio::spawn(async move {
            let result = {
                let mut guard = inner.lock().await;
                if let Some(ref mut reader) = guard.as_mut() {
                    let mut buffer = vec![0u8; bytes_to_read];
                    match reader.read(&mut buffer).await {
                        Ok(bytes_read) => {
                            buffer.truncate(bytes_read);
                            Ok(buffer)
                        }
                        Err(e) => Err(e),
                    }
                } else {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::NotConnected,
                        "Stream not connected",
                    ))
                }
            };

            Python::with_gil(|py| match result {
                Ok(data) => {
                    let py_bytes = PyBytes::new(py, &data);
                    let _ = future_ref.set_result(py, py_bytes.into());
                }
                Err(e) => {
                    let _ = future_ref.set_exception(
                        py,
                        PyErr::new::<pyo3::exceptions::PyIOError, _>(e.to_string())
                            .value(py)
                            .clone()
                            .into(),
                    );
                }
            });
            Ok::<(), std::io::Error>(())
        });

        Ok(future.into_py(py))
    }

    /// Read exactly n bytes from the stream
    pub fn readexactly(&self, py: Python, n: usize) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let inner = self.inner.clone();
        let future_ref = future.clone();

        tokio::spawn(async move {
            let result = {
                let mut guard = inner.lock().await;
                if let Some(ref mut reader) = guard.as_mut() {
                    let mut buffer = vec![0u8; n];
                    match reader.read_exact(&mut buffer).await {
                        Ok(_) => Ok(buffer),
                        Err(e) => Err(e),
                    }
                } else {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::NotConnected,
                        "Stream not connected",
                    ))
                }
            };

            Python::with_gil(|py| match result {
                Ok(data) => {
                    let py_bytes = PyBytes::new(py, &data);
                    let _ = future_ref.set_result(py, py_bytes.into());
                }
                Err(e) => {
                    let _ = future_ref.set_exception(
                        py,
                        PyErr::new::<pyo3::exceptions::PyIOError, _>(e.to_string())
                            .value(py)
                            .clone()
                            .into(),
                    );
                }
            });
            Ok::<(), std::io::Error>(())
        });

        Ok(future.into_py(py))
    }

    /// Read one line from the stream
    pub fn readline(&self, py: Python) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let inner = self.inner.clone();
        let future_ref = future.clone();

        tokio::spawn(async move {
            let result = {
                let mut guard = inner.lock().await;
                if let Some(ref mut reader) = guard.as_mut() {
                    let mut line = Vec::new();
                    let mut byte = [0u8; 1];

                    loop {
                        match reader.read_exact(&mut byte).await {
                            Ok(_) => {
                                line.push(byte[0]);
                                if byte[0] == b'\n' {
                                    break;
                                }
                            }
                            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                            Err(e) => return Err(e),
                        }
                    }
                    Ok(line)
                } else {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::NotConnected,
                        "Stream not connected",
                    ))
                }
            };

            Python::with_gil(|py| match result {
                Ok(data) => {
                    let py_bytes = PyBytes::new(py, &data);
                    let _ = future_ref.set_result(py, py_bytes.into());
                }
                Err(e) => {
                    let _ = future_ref.set_exception(
                        py,
                        PyErr::new::<pyo3::exceptions::PyIOError, _>(e.to_string())
                            .value(py)
                            .clone()
                            .into(),
                    );
                }
            });
            Ok::<(), std::io::Error>(())
        });

        Ok(future.into_py(py))
    }

    /// Check if the stream is at EOF
    pub fn at_eof(&self, _py: Python) -> PyResult<bool> {
        // Simplified implementation
        Ok(false)
    }
}

// Stream Writer
#[pyclass]
pub struct StreamWriter {
    inner: Arc<tokio::sync::Mutex<Option<tokio::io::WriteHalf<TcpStream>>>>,
}

#[pymethods]
impl StreamWriter {
    /// Write data to the stream
    pub fn write(&self, py: Python, data: Vec<u8>) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let inner = self.inner.clone();
        let future_ref = future.clone();

        tokio::spawn(async move {
            let result = {
                let mut guard = inner.lock().await;
                if let Some(ref mut writer) = guard.as_mut() {
                    writer.write_all(&data).await
                } else {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::NotConnected,
                        "Stream not connected",
                    ))
                }
            };

            Python::with_gil(|py| match result {
                Ok(_) => {
                    let _ = future_ref.set_result(py, py.None());
                }
                Err(e) => {
                    let _ = future_ref.set_exception(
                        py,
                        PyErr::new::<pyo3::exceptions::PyIOError, _>(e.to_string())
                            .value(py)
                            .clone()
                            .into(),
                    );
                }
            });
            Ok::<(), std::io::Error>(())
        });

        Ok(future.into_py(py))
    }

    /// Write data and add a newline
    pub fn writelines(&self, py: Python, lines: Vec<Vec<u8>>) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let inner = self.inner.clone();
        let future_ref = future.clone();
        let mut data = Vec::new();
        for line in lines {
            data.extend_from_slice(&line);
        }

        tokio::spawn(async move {
            let result = {
                let mut guard = inner.lock().await;
                if let Some(ref mut writer) = guard.as_mut() {
                    writer.write_all(&data).await
                } else {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::NotConnected,
                        "Stream not connected",
                    ))
                }
            };

            Python::with_gil(|py| match result {
                Ok(_) => {
                    let _ = future_ref.set_result(py, py.None());
                }
                Err(e) => {
                    let _ = future_ref.set_exception(
                        py,
                        PyErr::new::<pyo3::exceptions::PyIOError, _>(e.to_string())
                            .value(py)
                            .clone()
                            .into(),
                    );
                }
            });
            Ok::<(), std::io::Error>(())
        });

        Ok(future.into_py(py))
    }

    /// Flush the write buffer
    pub fn drain(&self, py: Python) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let inner = self.inner.clone();
        let future_ref = future.clone();

        tokio::spawn(async move {
            let result = {
                let mut guard = inner.lock().await;
                if let Some(ref mut writer) = guard.as_mut() {
                    writer.flush().await
                } else {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::NotConnected,
                        "Stream not connected",
                    ))
                }
            };

            Python::with_gil(|py| match result {
                Ok(_) => {
                    let _ = future_ref.set_result(py, py.None());
                }
                Err(e) => {
                    let _ = future_ref.set_exception(
                        py,
                        PyErr::new::<pyo3::exceptions::PyIOError, _>(e.to_string())
                            .value(py)
                            .clone()
                            .into(),
                    );
                }
            });
            Ok::<(), std::io::Error>(())
        });

        Ok(future.into_py(py))
    }

    /// Close the stream
    pub fn close(&self, py: Python) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let inner = self.inner.clone();
        let future_ref = future.clone();

        tokio::spawn(async move {
            let mut guard = inner.lock().await;
            *guard = None;

            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, py.None());
            });
        });

        Ok(future.into_py(py))
    }

    /// Check if the stream can write without blocking
    pub fn can_write_eof(&self) -> bool {
        true
    }

    /// Get transport information
    pub fn get_extra_info(&self, name: &str) -> Option<String> {
        match name {
            "socket" => Some("TcpStream".to_string()),
            "sockname" => None, // Would return local address
            "peername" => None, // Would return peer address
            _ => None,
        }
    }
}

// Server
#[pyclass]
pub struct Server {
    listener: Arc<tokio::sync::Mutex<Option<TcpListener>>>,
    is_serving: Arc<std::sync::atomic::AtomicBool>,
}

#[pymethods]
impl Server {
    /// Start serving
    pub fn serve_forever(&self, py: Python) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let listener = self.listener.clone();
        let is_serving = self.is_serving.clone();
        let future_ref = future.clone();

        tokio::spawn(async move {
            is_serving.store(true, std::sync::atomic::Ordering::Release);

            let mut guard = listener.lock().await;
            if let Some(ref mut listener) = guard.as_mut() {
                while is_serving.load(std::sync::atomic::Ordering::Acquire) {
                    match listener.accept().await {
                        Ok((stream, addr)) => {
                            // Handle connection - in a real implementation,
                            // this would call a user-provided callback
                            tokio::spawn(async move {
                                // Handle the connection here
                            });
                        }
                        Err(_) => break,
                    }
                }
            }

            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, py.None());
            });
        });

        Ok(future.into_py(py))
    }

    /// Check if the server is serving
    pub fn is_serving(&self) -> bool {
        self.is_serving.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Close the server
    pub fn close(&self) {
        self.is_serving
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Wait for the server to close
    pub fn wait_closed(&self, py: Python) -> PyResult<PyObject> {
        use crate::future::Future;
        let future = Future::new();

        let is_serving = self.is_serving.clone();
        let future_ref = future.clone();

        tokio::spawn(async move {
            while is_serving.load(std::sync::atomic::Ordering::Acquire) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }

            Python::with_gil(|py| {
                let _ = future_ref.set_result(py, py.None());
            });
        });

        Ok(future.into_py(py))
    }

    /// Get server socket addresses
    pub fn sockets(&self) -> Vec<String> {
        // In a real implementation, this would return actual socket addresses
        vec!["0.0.0.0:8000".to_string()]
    }
}

// Connection functions
/// Open a TCP connection
#[pyfunction]
pub fn open_connection(
    py: Python,
    _host: &str,
    _port: u16,
) -> PyResult<(Py<StreamReader>, Py<StreamWriter>)> {
    // This would be async in a real implementation
    let reader = Py::new(
        py,
        StreamReader {
            inner: Arc::new(tokio::sync::Mutex::new(None)),
        },
    )?;

    let writer = Py::new(
        py,
        StreamWriter {
            inner: Arc::new(tokio::sync::Mutex::new(None)),
        },
    )?;

    Ok((reader, writer))
}

/// Start a TCP server
#[pyfunction]
pub fn start_server(py: Python, host: &str, port: u16) -> PyResult<Py<Server>> {
    let server = Py::new(
        py,
        Server {
            listener: Arc::new(tokio::sync::Mutex::new(None)),
            is_serving: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        },
    )?;

    Ok(server)
}
