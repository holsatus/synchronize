//! Synchronization primitive for initializing a value once, allowing others to await a reference to the value.

use core::cell::Cell;
use core::mem::MaybeUninit;
use core::sync::atomic::{AtomicBool, Ordering};

use maitake_sync::WaitQueue;

/// A synchronization primitive that initializes a value once and allows others to await it.
///
/// The value may be set by calling [`OnceLock::init`] or [`OnceLock::get_or_init`].
/// All tasks waiting in [`OnceLock::get`] are woken when the value is first set.
pub struct OnceLock<T> {
    init: AtomicBool,
    data: Cell<MaybeUninit<T>>,
    wait: WaitQueue,
}

impl<T> Default for OnceLock<T> {
    fn default() -> Self {
        Self::new()
    }
}

unsafe impl<T: Send> Send for OnceLock<T> {}
unsafe impl<T: Send + Sync> Sync for OnceLock<T> {}

impl<T> OnceLock<T> {
    /// Creates a new uninitialized `OnceLock`.
    pub const fn new() -> Self {
        Self {
            init: AtomicBool::new(false),
            data: Cell::new(MaybeUninit::zeroed()),
            wait: WaitQueue::new(),
        }
    }

    /// Returns a reference to the value, waiting asynchronously until it is initialized.
    pub async fn get(&self) -> &T {
        loop {
            let waker = self.wait.wait();
            match self.try_get() {
                Some(data) => return data,
                None => {
                    let res = waker.await;
                    debug_assert!(res.is_ok());
                }
            }
        }
    }

    /// Returns a reference to the value if it has been initialized, or `None` otherwise.
    pub fn try_get(&self) -> Option<&T> {
        if self.init.load(Ordering::Acquire) {
            Some(unsafe { self.get_ref_unchecked() })
        } else {
            None
        }
    }

    /// Sets the value of the lock.
    ///
    /// Returns `Ok(())` on success, or `Err(value)` if the lock was already initialized.
    pub fn init(&self, value: T) -> Result<(), T> {
        // Critical section is required to ensure that the value is
        // not simultaneously initialized elsewhere at the same time.
        let result = critical_section::with(|_| {
            // If the value is not set, set it and return Ok.
            if !self.init.load(Ordering::Acquire) {
                self.data.set(MaybeUninit::new(value));
                self.init.store(true, Ordering::Release);
                Ok(())

            // Otherwise return an error with the given value.
            } else {
                Err(value)
            }
        });

        if result.is_ok() {
            self.wait.wake_all();
        }

        result
    }

    /// Returns a reference to the value, initializing it with `f` if not already set.
    pub fn get_or_init<F>(&self, f: F) -> &T
    where
        F: FnOnce() -> T,
    {
        // Critical section is required to ensure that the value is
        // not simultaneously initialized elsewhere at the same time.
        let initialized = critical_section::with(|_| {
            // If the value is not set, set it.
            if !self.init.load(Ordering::Acquire) {
                self.data.set(MaybeUninit::new(f()));
                self.init.store(true, Ordering::Release);
                true
            } else {
                false
            }
        });

        if initialized {
            self.wait.wake_all();
        }

        // Return a reference to the value.
        unsafe { self.get_ref_unchecked() }
    }

    /// Consumes the lock and returns the value, or `None` if it was never initialized.
    pub fn into_inner(self) -> Option<T> {
        if self.init.load(Ordering::Acquire) {
            Some(unsafe { self.data.into_inner().assume_init() })
        } else {
            None
        }
    }

    /// Removes and returns the value, leaving the lock uninitialized.
    ///
    /// Returns `None` if the lock was not initialized.
    pub fn take(&mut self) -> Option<T> {
        // If the value is set, uninitialize the lock and return the value.
        critical_section::with(|_| {
            if self.init.load(Ordering::Acquire) {
                let val = unsafe { self.data.replace(MaybeUninit::zeroed()).assume_init() };
                self.init.store(false, Ordering::Release);
                Some(val)

            // Otherwise return None.
            } else {
                None
            }
        })
    }

    /// Returns `true` if the lock has been initialized.
    pub fn is_set(&self) -> bool {
        self.init.load(Ordering::Acquire)
    }

    /// Returns a reference to the value.
    ///
    /// # Safety
    ///
    /// The lock must be initialized before calling this.
    unsafe fn get_ref_unchecked(&self) -> &T {
        unsafe { (*self.data.as_ptr()).assume_init_ref() }
    }
}

#[cfg(test)]
mod tests {
    use futures::task::SpawnExt;
    use portable_atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn test_init_and_try_get() {
        let lock = OnceLock::new();
        assert_eq!(lock.try_get(), None);
        assert_eq!(lock.is_set(), false);
        let v = 42;
        assert_eq!(lock.init(v), Ok(()));
        assert_eq!(lock.is_set(), true);
        assert_eq!(lock.try_get(), Some(&v));
        assert_eq!(lock.try_get(), Some(&v));

        let v = 43;
        assert_eq!(lock.init(v), Err(v));
        assert_eq!(lock.is_set(), true);
        assert_eq!(lock.try_get(), Some(&42));
    }

    #[test]
    fn test_get_or_init() {
        let lock = OnceLock::new();
        assert_eq!(lock.try_get(), None);
        assert_eq!(lock.is_set(), false);
        let v = lock.get_or_init(|| 42);
        assert_eq!(v, &42);
        assert_eq!(lock.is_set(), true);
        assert_eq!(lock.try_get(), Some(&42));

        let v = lock.get_or_init(|| 43);
        assert_eq!(v, &42);
        assert_eq!(lock.is_set(), true);
        assert_eq!(lock.try_get(), Some(&42));
    }

    #[test]
    fn test_static_usage() {
        static LOCK: OnceLock<i32> = OnceLock::new();
        let v: &'static i32 = LOCK.get_or_init(|| 42);
        assert_eq!(v, &42);

        let v: &'static i32 = LOCK.get_or_init(|| 43);
        assert_eq!(v, &42);
    }

    #[test]
    fn test_get_returns_initialized_value() {
        static LOCK: OnceLock<i32> = OnceLock::new();
        assert!(LOCK.init(42).is_ok());
        futures_executor::block_on(async {
            let v: &'static i32 = LOCK.get().await;
            assert_eq!(v, &42);
        });
    }

    #[test]
    fn test_into_inner_when_initialized() {
        let lock: OnceLock<i32> = OnceLock::new();
        let v = lock.get_or_init(|| 42);
        assert_eq!(v, &42);
        assert_eq!(lock.into_inner(), Some(42));
    }

    #[test]
    fn test_take_and_reinitialize() {
        let mut lock: OnceLock<i32> = OnceLock::new();

        assert_eq!(lock.get_or_init(|| 42), &42);
        assert_eq!(lock.is_set(), true);

        assert_eq!(lock.take(), Some(42));
        assert_eq!(lock.is_set(), false);
        assert_eq!(lock.get_or_init(|| 43), &43);
        assert_eq!(lock.is_set(), true);
    }

    #[test]
    fn test_into_inner_when_uninitialized() {
        let lock: OnceLock<i32> = OnceLock::new();
        assert_eq!(lock.into_inner(), None);
    }

    #[test]
    fn test_take_when_uninitialized() {
        let mut lock: OnceLock<i32> = OnceLock::new();
        assert_eq!(lock.take(), None);
    }

    #[test]
    fn test_get_or_init_calls_initializer_once() {
        let init_calls = AtomicUsize::new(0);
        let lock = OnceLock::new();

        assert_eq!(
            lock.get_or_init(|| {
                init_calls.fetch_add(1, Ordering::Relaxed);
                77
            }),
            &77
        );
        assert_eq!(
            lock.get_or_init(|| {
                init_calls.fetch_add(1, Ordering::Relaxed);
                88
            }),
            &77
        );

        assert_eq!(init_calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_default_constructor() {
        let lock: OnceLock<i32> = OnceLock::default();
        assert_eq!(lock.try_get(), None);
        assert_eq!(lock.is_set(), false);
    }

    #[test]
    fn test_get_waits_for_init() {
        static LOCK: OnceLock<i32> = OnceLock::new();
        let mut spawner = futures_executor::LocalPool::new();

        spawner
            .spawner()
            .spawn(async {
                let value = LOCK.get().await;
                assert_eq!(value, &55);
            })
            .unwrap();

        spawner
            .spawner()
            .spawn(async {
                futures::future::ready(()).await;
                assert_eq!(LOCK.init(55), Ok(()));
            })
            .unwrap();

        spawner.run();
    }
}
