//! A lazily-initialized static value.
//!
//! A [`LazyLock`] is initialized on first access using the function provided
//! at construction time. Subsequent accesses return the cached value.

use core::cell::UnsafeCell;
use core::mem::ManuallyDrop;
use portable_atomic::{AtomicBool, Ordering};

/// The `LazyLock` is a synchronization primitive that allows for
/// initializing a value once, and allowing others to obtain a
/// reference to the value. This is useful for lazy initialization of
/// a static value.
pub struct LazyLock<T> {
    init: AtomicBool,
    data: UnsafeCell<Data<T>>,
}

union Data<T> {
    value: ManuallyDrop<T>,
    f: ManuallyDrop<fn() -> T>,
}

unsafe impl<T: Send> Send for LazyLock<T> {}
unsafe impl<T: Send + Sync> Sync for LazyLock<T> {}

impl<T> LazyLock<T> {
    /// Creates a new `LazyLock` with `init_fn` as the initialization function.
    pub const fn new(init_fn: fn() -> T) -> Self {
        Self {
            init: AtomicBool::new(false),
            data: UnsafeCell::new(Data {
                f: ManuallyDrop::new(init_fn),
            }),
        }
    }

    /// Returns a reference to the value, initializing it first if necessary.
    #[inline]
    pub fn get(&self) -> &T {
        self.ensure_init_fast();
        unsafe { &(*self.data.get()).value }
    }

    /// Consumes the `LazyLock` and returns the value, initializing it first if necessary.
    #[inline]
    pub fn into_inner(self) -> T {
        self.ensure_init_fast();
        let this = ManuallyDrop::new(self);
        let data = unsafe { core::ptr::read(&this.data) }.into_inner();

        ManuallyDrop::into_inner(unsafe { data.value })
    }

    /// Ensures the value is initialized, using a fast non-critical-section check first.
    ///
    /// When this function returns, `self.data` is guaranteed to be initialized
    /// and visible on the current core.
    #[inline]
    fn ensure_init_fast(&self) {
        if !self.init.load(Ordering::Acquire) {
            self.ensure_init();
        }
    }

    /// Initializes the value inside a critical section if not already done.
    ///
    /// When this function returns, `self.data` is guaranteed to be initialized
    /// and visible on the current core.
    fn ensure_init(&self) {
        critical_section::with(|_| {
            if !self.init.load(Ordering::Acquire) {
                let data = unsafe { &mut *self.data.get() };
                let f = unsafe { ManuallyDrop::take(&mut data.f) };
                let value = f();
                data.value = ManuallyDrop::new(value);

                self.init.store(true, Ordering::Release);
            }
        });
    }
}

impl<T> Drop for LazyLock<T> {
    fn drop(&mut self) {
        if self.init.load(Ordering::Acquire) {
            unsafe { ManuallyDrop::drop(&mut self.data.get_mut().value) };
        } else {
            unsafe { ManuallyDrop::drop(&mut self.data.get_mut().f) };
        }
    }
}

#[cfg(test)]
mod tests {
    use portable_atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn test_get_initializes_once() {
        static INIT_COUNT: AtomicUsize = AtomicUsize::new(0);

        fn init_value() -> usize {
            INIT_COUNT.fetch_add(1, Ordering::Relaxed) + 100
        }

        let before = INIT_COUNT.load(Ordering::Relaxed);
        let lock = LazyLock::new(init_value);
        assert_eq!(*lock.get(), 100);
        assert_eq!(*lock.get(), 100);
        assert_eq!(INIT_COUNT.load(Ordering::Relaxed) - before, 1);
    }

    #[test]
    fn test_into_inner_initializes_once() {
        static INIT_COUNT: AtomicUsize = AtomicUsize::new(0);

        fn init_value() -> usize {
            INIT_COUNT.fetch_add(1, Ordering::Relaxed) + 100
        }

        let before = INIT_COUNT.load(Ordering::Relaxed);
        let lock = LazyLock::new(init_value);
        let value = lock.into_inner();
        assert_eq!(value, 100);
        assert_eq!(INIT_COUNT.load(Ordering::Relaxed) - before, 1);
    }

    #[test]
    fn test_into_inner_reuses_preinitialized_value() {
        static INIT_COUNT: AtomicUsize = AtomicUsize::new(0);

        fn init_value() -> usize {
            INIT_COUNT.fetch_add(1, Ordering::Relaxed) + 100
        }

        let before = INIT_COUNT.load(Ordering::Relaxed);
        let lock = LazyLock::new(init_value);
        assert_eq!(*lock.get(), 100);
        let value = lock.into_inner();
        assert_eq!(value, 100);
        assert_eq!(INIT_COUNT.load(Ordering::Relaxed) - before, 1);
    }

    #[test]
    fn test_drop_without_initialization() {
        static INIT_COUNT: AtomicUsize = AtomicUsize::new(0);

        fn init_value() -> usize {
            INIT_COUNT.fetch_add(1, Ordering::Relaxed) + 100
        }

        let before = INIT_COUNT.load(Ordering::Relaxed);
        let lock = LazyLock::new(init_value);
        drop(lock);
        assert_eq!(INIT_COUNT.load(Ordering::Relaxed), before);
    }

    #[test]
    fn test_ensure_init_when_already_initialized() {
        static INIT_COUNT: AtomicUsize = AtomicUsize::new(0);

        fn init_value() -> usize {
            INIT_COUNT.fetch_add(1, Ordering::Relaxed) + 100
        }

        let before = INIT_COUNT.load(Ordering::Relaxed);
        let lock = LazyLock::new(init_value);
        assert_eq!(*lock.get(), 100);
        lock.ensure_init();
        assert_eq!(*lock.get(), 100);
        assert_eq!(INIT_COUNT.load(Ordering::Relaxed) - before, 1);
    }
}
