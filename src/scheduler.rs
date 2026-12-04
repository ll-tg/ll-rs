//! Process-local interval scheduling for native Rust callbacks.

use std::{
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{Arc, Condvar, Mutex},
    thread::{self, JoinHandle},
    time::Duration,
};

type Callback = Arc<dyn Fn() + Send + Sync + 'static>;

/// Repeats native callbacks on dedicated threads until `stop` is called.
/// Each task runs serially and its first invocation occurs after one interval.
pub struct IntervalScheduler {
    tasks: Vec<(Duration, Callback)>,
    state: Arc<(Mutex<bool>, Condvar)>,
    workers: Vec<JoinHandle<()>>,
}

impl Default for IntervalScheduler {
    fn default() -> Self {
        Self::new()
    }
}

impl IntervalScheduler {
    pub fn new() -> Self {
        Self {
            tasks: Vec::new(),
            state: Arc::new((Mutex::new(true), Condvar::new())),
            workers: Vec::new(),
        }
    }

    /// Adds a callback. Zero-length intervals are ignored.
    pub fn add<F>(&mut self, every: Duration, callback: F) -> bool
    where
        F: Fn() + Send + Sync + 'static,
    {
        if every.is_zero() {
            return false;
        }
        self.tasks.push((every, Arc::new(callback)));
        true
    }

    /// Starts each registered task once; returns false if already running.
    pub fn start(&mut self) -> bool {
        let (lock, _) = &*self.state;
        let Ok(mut stopped) = lock.lock() else {
            return false;
        };
        if !*stopped {
            return false;
        }
        *stopped = false;
        drop(stopped);

        for (every, callback) in self.tasks.clone() {
            let state = Arc::clone(&self.state);
            self.workers.push(thread::spawn(move || loop {
                let (lock, wake) = &*state;
                let Ok(stopped) = lock.lock() else {
                    return;
                };
                let waited = wake.wait_timeout_while(stopped, every, |stopped| !*stopped);
                let Ok((stopped, timeout)) = waited else {
                    return;
                };
                if *stopped {
                    return;
                }
                if timeout.timed_out() {
                    let _ = catch_unwind(AssertUnwindSafe(|| callback()));
                }
            }));
        }
        true
    }

    /// Signals workers and joins them, including currently executing callbacks.
    pub fn stop(&mut self) {
        let (lock, wake) = &*self.state;
        if let Ok(mut stopped) = lock.lock() {
            *stopped = true;
            wake.notify_all();
        }
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }

    pub fn is_running(&self) -> bool {
        let (lock, _) = &*self.state;
        lock.lock().map(|stopped| !*stopped).unwrap_or(false)
    }
}

impl Drop for IntervalScheduler {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::IntervalScheduler;
    use std::{
        sync::{
            atomic::{AtomicBool, AtomicUsize, Ordering},
            Arc, Condvar, Mutex,
        },
        thread,
        time::{Duration, Instant},
    };

    #[test]
    fn scheduler_is_idempotent_and_stop_joins_active_callback() {
        let mut scheduler = IntervalScheduler::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicBool::new(false));
        let done = Arc::new(AtomicBool::new(false));
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        assert!(!scheduler.add(Duration::ZERO, || panic!("zero interval ran")));

        let calls_for_task = Arc::clone(&calls);
        let entered_for_task = Arc::clone(&entered);
        let gate_for_task = Arc::clone(&gate);
        assert!(scheduler.add(Duration::from_millis(5), move || {
            calls_for_task.fetch_add(1, Ordering::SeqCst);
            entered_for_task.store(true, Ordering::SeqCst);
            let (lock, wake) = &*gate_for_task;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = wake.wait(released).unwrap();
            }
        }));

        assert!(scheduler.start());
        assert!(!scheduler.start());
        let deadline = Instant::now() + Duration::from_secs(1);
        while !entered.load(Ordering::SeqCst) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(entered.load(Ordering::SeqCst));

        let done_after_stop = Arc::clone(&done);
        let stopper = thread::spawn(move || {
            scheduler.stop();
            done_after_stop.store(true, Ordering::SeqCst);
            scheduler
        });
        thread::sleep(Duration::from_millis(10));
        assert!(!done.load(Ordering::SeqCst));
        let (lock, wake) = &*gate;
        *lock.lock().unwrap() = true;
        wake.notify_all();
        let scheduler = stopper.join().unwrap();
        assert!(!scheduler.is_running());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
