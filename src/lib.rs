use pyo3::prelude::*;
use pyo3::types::PyModule;
use pyo3::Bound;

pub mod coroutines;
pub mod errors;
pub mod event_loop;
pub mod future;
pub mod io;
pub mod queue;
pub mod sync;
pub mod task;
pub mod time;

use event_loop::EventLoop;
use future::Future;
use io::{Server, StreamReader, StreamWriter};
use queue::{LifoQueue, PriorityQueue, Queue};
use sync::{Condition, Event, Lock, Semaphore};
use task::Task;

/// A Python module implemented in Rust.
#[pymodule]
fn pyo3_asyncio_alt(m: &Bound<'_, PyModule>) -> PyResult<()> {
    // Event Loop
    m.add_class::<EventLoop>()?;

    // Tasks and Futures
    m.add_class::<Task>()?;
    m.add_class::<Future>()?;

    // Synchronization primitives
    m.add_class::<Lock>()?;
    m.add_class::<Semaphore>()?;
    m.add_class::<Event>()?;
    m.add_class::<Condition>()?;

    // Queues
    m.add_class::<Queue>()?;
    m.add_class::<LifoQueue>()?;
    m.add_class::<PriorityQueue>()?;

    // I/O
    m.add_class::<StreamReader>()?;
    m.add_class::<StreamWriter>()?;
    m.add_class::<Server>()?;

    // Coroutine functions
    m.add_function(wrap_pyfunction!(coroutines::sleep, m)?)?;
    m.add_function(wrap_pyfunction!(coroutines::wait_for, m)?)?;
    m.add_function(wrap_pyfunction!(coroutines::gather, m)?)?;
    m.add_function(wrap_pyfunction!(coroutines::create_task, m)?)?;
    m.add_function(wrap_pyfunction!(coroutines::run, m)?)?;
    m.add_function(wrap_pyfunction!(coroutines::get_event_loop, m)?)?;
    m.add_function(wrap_pyfunction!(coroutines::new_event_loop, m)?)?;
    m.add_function(wrap_pyfunction!(coroutines::set_event_loop, m)?)?;

    // Time functions
    m.add_function(wrap_pyfunction!(time::call_later, m)?)?;
    m.add_function(wrap_pyfunction!(time::call_at, m)?)?;

    Ok(())
}
