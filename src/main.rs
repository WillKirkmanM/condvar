use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, Thread};
use std::time::Duration;

// We build a simple SpinLock so we have full control over the unlocking
// mechanics, which `std::sync::MutexGuard` prevents in safe Rust.

pub struct SpinLock<T> {
    locked: AtomicBool,
    data: UnsafeCell<T>,
}

unsafe impl<T: Send> Sync for SpinLock<T> {}

pub struct SpinLockGuard<'a, T> {
    lock: &'a SpinLock<T>,
}

impl<T> SpinLock<T> {
    pub fn new(data: T) -> Self {
        Self {
            locked: AtomicBool::new(false),
            data: UnsafeCell::new(data),
        }
    }

    pub fn lock(&self) -> SpinLockGuard<T> {
        // Spin until we acquire the lock
        while self.locked.swap(true, Ordering::Acquire) {
            std::hint::spin_loop();
        }
        SpinLockGuard { lock: self }
    }

    /// Unsafe manual unlock. Only our Condvar should call this.
    unsafe fn unlock(&self) {
        self.locked.store(false, Ordering::Release);
    }
}

// Automatically unlock when the guard goes out of scope
impl<T> Drop for SpinLockGuard<'_, T> {
    fn drop(&mut self) {
        unsafe {
            self.lock.unlock();
        }
    }
}

impl<T> Deref for SpinLockGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        unsafe { &*self.lock.data.get() }
    }
}

impl<T> DerefMut for SpinLockGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        unsafe { &mut *self.lock.data.get() }
    }
}

pub struct Condvar {
    // A FIFO queue of parked threads waiting to be woken up.
    // We use Rust's standard Mutex just to protect the queue internals.
    waiters: StdMutex<VecDeque<Thread>>,
}

impl Condvar {
    pub fn new() -> Self {
        Condvar {
            waiters: StdMutex::new(VecDeque::new()),
        }
    }

    /// Blocks the current thread until this condition variable receives a notification.
    pub fn wait<'a, T>(&self, guard: SpinLockGuard<'a, T>) -> SpinLockGuard<'a, T> {
        let current_thread = thread::current();

        // 1. Register ourselves in the wait queue *before* unlocking.
        // This prevents the "missed wakeup" race condition.
        self.waiters.lock().unwrap().push_back(current_thread);

        // 2. Safely unlock the associated user mutex.
        let lock = guard.lock;
        std::mem::forget(guard); // Prevent the Drop impl from running so we don't unlock twice
        unsafe {
            lock.unlock();
        }

        // 3. Put the current thread to sleep.
        // std::thread::park() gracefully handles the scenario where unpark()
        // was called right before park() is executed.
        thread::park();

        // 4. Re-acquire the lock before returning control to the user.
        lock.lock()
    }

    /// Wakes up a single waiting thread (if any).
    pub fn notify_one(&self) {
        let mut waiters = self.waiters.lock().unwrap();
        if let Some(thread) = waiters.pop_front() {
            thread.unpark();
        }
    }

    /// Wakes up all waiting threads.
    pub fn notify_all(&self) {
        let mut waiters = self.waiters.lock().unwrap();
        for thread in waiters.drain(..) {
            thread.unpark();
        }
    }
}

fn main() {
    let state = Arc::new(SpinLock::new(false));
    let cvar = Arc::new(Condvar::new());

    let state_clone = Arc::clone(&state);
    let cvar_clone = Arc::clone(&cvar);

    // Spawn a worker thread
    thread::spawn(move || {
        println!("Worker: Doing some heavy work for 2 seconds...");
        thread::sleep(Duration::from_secs(2));

        let mut ready = state_clone.lock();
        *ready = true;
        println!("Worker: Work done, state updated. Notifying main thread!");

        cvar_clone.notify_one();
    });

    // Main thread execution
    let mut ready = state.lock();
    println!("Main: Waiting for worker...");

    // Always wait inside a while loop to protect against spurious wakeups
    while !*ready {
        ready = cvar.wait(ready);
    }

    println!("Main: Resumed! Final state is: {}", *ready);
}
