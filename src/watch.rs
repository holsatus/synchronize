use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use maitake_sync::wait_queue::{Wait, WaitQueue};
use mutex::{BlockingMutex, ConstInit, ScopedRawMutex};

use pin_project::pin_project;

/// A watch channel for broadcasting the latest value to multiple receivers.
///
/// A `Watch` stores a single shared value. A [`Sender`] can update it at any time, and
/// each [`Receiver`] independently tracks whether it has seen the latest value. Receivers
/// can either wait for the value to *change* or wait for *any* value to be present.
pub struct Watch<T, M: ScopedRawMutex> {
    state: BlockingMutex<M, State<T>>,
    queue: WaitQueue<M>,
}

impl<T: Clone, M: ScopedRawMutex + ConstInit> Default for Watch<T, M> {
    fn default() -> Self {
        Self::new()
    }
}

struct State<T> {
    value: Option<T>,
    index: usize,
}

impl<T: Clone, M: ScopedRawMutex> Watch<T, M> {
    /// Creates a new, empty `Watch`.
    pub const fn new() -> Self
    where
        M: ConstInit,
    {
        Self {
            queue: WaitQueue::new_with_raw_mutex(M::INIT),
            state: BlockingMutex::new(State {
                value: None,
                index: 0,
            }),
        }
    }

    /// Returns a [`Sender`] handle to this watch.
    pub fn sender(&self) -> Sender<'_, T, M> {
        Sender { watch: self }
    }

    /// Returns a [`Receiver`] handle to this watch.
    ///
    /// The receiver will only observe values sent *after* its creation.
    pub fn receiver(&self) -> Receiver<'_, T, M> {
        Receiver {
            watch: self,
            index: self.get_message_index(),
        }
    }

    /// Returns the current value, or `None` if no value has been sent yet.
    pub fn try_get(&self) -> Option<T> {
        self.inner_getter(None, None).map(|(value, _)| value)
    }

    /// Returns `true` if the current value equals `other`.
    ///
    /// Returns `false` if the watch holds no value or the value does not match.
    pub fn is(&self, other: &T) -> bool
    where
        T: PartialEq,
    {
        self.state
            .with_lock(|state| state.value.as_ref().is_some_and(|inner| inner == other))
    }

    /// Returns the current value if it satisfies `pred`, or `None` otherwise.
    pub fn try_get_and(&self, mut pred: impl FnMut(&T) -> bool) -> Option<T> {
        self.inner_getter(None, Some(&mut pred))
            .map(|(value, _)| value)
    }

    /// Returns the current message index.
    ///
    /// The index is incremented each time a value is sent. [`Receiver`] handles use
    /// this to track which values they have already seen.
    pub fn get_message_index(&self) -> usize {
        self.state.with_lock(|state| state.index)
    }

    /// Sends a new value, overwriting the previous one, and wakes all waiting receivers.
    pub fn send(&self, value: T) {
        self.state.with_lock(|state| {
            state.index = state.index.wrapping_add(1);
            state.value = Some(value);
        });
        self.queue.wake_all();
    }

    /// Modifies the current value in-place and wakes all waiting receivers.
    ///
    /// The closure is only called if a value is already present; if the watch is
    /// empty, this method has no effect.
    pub fn modify(&self, value: impl FnOnce(&mut T)) {
        self.state.with_lock(|state| {
            if let Some(inner) = state.value.as_mut() {
                state.index = state.index.wrapping_add(1);
                value(inner);
            }
        });
        self.queue.wake_all();
    }

    // Returns the current value if it is newer than `index` (when given) and satisfies `pred` (when given).
    #[inline]
    fn inner_getter(
        &self,
        index: Option<usize>,
        pred: Option<&mut dyn FnMut(&T) -> bool>,
    ) -> Option<(T, usize)> {
        self.state.with_lock(|state| {
            // Check if the Watch's index is newer (different) than our own.
            if index.is_some_and(|index| state.index.wrapping_sub(index) == 0) {
                return None;
            }

            // Get a reference to the value (if any)
            let value = state.value.as_ref()?;

            // Test whether the predicate function (if any) is happy
            if pred.is_some_and(|pred| !pred(value)) {
                return None;
            }

            Some((value.clone(), state.index))
        })
    }
}

/// A handle that allows receiving values from a [`Watch`].
///
/// Each `Receiver` independently tracks which value it has most recently seen,
/// allowing multiple receivers to independently observe changes.
pub struct Receiver<'a, T, M: ScopedRawMutex> {
    watch: &'a Watch<T, M>,
    index: usize,
}

impl<'a, T: Clone, M: ScopedRawMutex> Receiver<'a, T, M> {
    /// Returns a future that resolves with the next value that differs from the last seen.
    ///
    /// Waits until a new value has been sent since this receiver last observed one.
    pub fn changed(&mut self) -> WatchChanged<'_, 'a, T, M> {
        WatchChanged::new(self)
    }

    /// Returns the current value if it has changed since this receiver last observed one.
    ///
    /// Returns `None` if no new value is available.
    pub fn try_changed(&mut self) -> Option<T> {
        self.watch
            .inner_getter(Some(self.index), None)
            .map(|(value, index)| {
                self.index = index;
                value
            })
    }

    /// Returns a future that resolves with the next changed value satisfying `pred`.
    ///
    /// Waits until a new value has been sent since this receiver last observed one,
    /// and that value satisfies the predicate.
    pub fn changed_and<F: FnMut(&T) -> bool>(
        &mut self,
        pred: F,
    ) -> WatchChangedAnd<'_, 'a, T, F, M> {
        WatchChangedAnd::new(self, pred)
    }

    /// Returns the current value if it has changed and satisfies `pred`.
    ///
    /// Returns `None` if no new value is available or the predicate is not satisfied.
    pub fn try_changed_and(&mut self, mut pred: impl FnMut(&T) -> bool) -> Option<T> {
        self.watch
            .inner_getter(Some(self.index), Some(&mut pred))
            .map(|(value, index)| {
                self.index = index;
                value
            })
    }

    /// Returns a future that resolves with the current value, waiting until one is present.
    ///
    /// Unlike [`Receiver::changed`], this does not require the value to be new; it will
    /// return the current value even if this receiver has already seen it.
    pub fn get(&mut self) -> WatchGet<'_, 'a, T, M> {
        WatchGet::new(self)
    }

    /// Returns the current value, or `None` if no value has been sent yet.
    ///
    /// Unlike [`Receiver::try_changed`], this does not check whether the value is new.
    pub fn try_get(&mut self) -> Option<T> {
        self.watch.inner_getter(None, None).map(|(value, index)| {
            self.index = index;
            value
        })
    }

    /// Returns a future that resolves with the current value once it satisfies `pred`.
    ///
    /// Waits until a value is present and satisfies the predicate. The value does not
    /// need to be new since this receiver last observed one.
    pub fn get_and<F: FnMut(&T) -> bool>(&mut self, pred: F) -> WatchGetAnd<'_, 'a, T, F, M> {
        WatchGetAnd::new(self, pred)
    }

    /// Returns the current value if it satisfies `pred`, or `None` otherwise.
    ///
    /// Unlike [`Receiver::try_changed_and`], this does not check whether the value is new.
    pub fn try_get_and(&mut self, mut pred: impl FnMut(&T) -> bool) -> Option<T> {
        self.watch
            .inner_getter(None, Some(&mut pred))
            .map(|(value, index)| {
                self.index = index;
                value
            })
    }
}

/// Shared polling logic for the Watch receiver futures.
///
/// Tries `try_receive` immediately; if it returns `None`, polls the wait handle to
/// register the waker and returns `Poll::Pending`. On a spurious wakeup the wait
/// handle is re-created and the function recurses to try again immediately.
fn poll_receiver<'a, T, M: ScopedRawMutex>(
    mut wait: Pin<&mut Wait<'a, M>>,
    cx: &mut Context<'_>,
    queue: &'a WaitQueue<M>,
    mut try_receive: impl FnMut() -> Option<T>,
) -> Poll<T> {
    // Try to get the value immediately
    if let Some(value) = try_receive() {
        return Poll::Ready(value);
    }

    // A high-priority tasks *could* have updated the value
    // at this point and woken the task up, resulting in the
    // following poll being ready, so we need to reregister
    // and try to poll again immediately. This is however
    // extremely rare, so we optimized for the common case.

    // Go to sleep if waker is still valid
    if wait.as_mut().poll(cx).is_pending() {
        return Poll::Pending;
    }

    // Re-register the waker, and poll again immediately
    wait.as_mut().set(queue.wait());
    poll_receiver(wait, cx, queue, try_receive)
}

/// Future that resolves with the next value that differs from the last seen by a [`Receiver`].
///
/// Obtained by calling [`Receiver::changed`].
#[pin_project]
#[must_use = "futures do nothing unless `.await`ed or `poll`ed"]
pub struct WatchChanged<'r, 'a, T, M: ScopedRawMutex> {
    receiver: &'r mut Receiver<'a, T, M>,
    #[pin]
    wait: Wait<'a, M>,
}

impl<'r, 'a, T: Clone, M: ScopedRawMutex> WatchChanged<'r, 'a, T, M> {
    pub(crate) fn new(receiver: &'r mut Receiver<'a, T, M>) -> Self {
        let wait = receiver.watch.queue.wait();
        Self { receiver, wait }
    }
}

impl<'r, 'a, T: Clone, M: ScopedRawMutex> Future for WatchChanged<'r, 'a, T, M> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().project();
        poll_receiver(this.wait, cx, &this.receiver.watch.queue, || {
            this.receiver.try_changed()
        })
    }
}

/// Future that resolves with the next changed value satisfying a predicate.
///
/// Obtained by calling [`Receiver::changed_and`].
#[pin_project]
#[must_use = "futures do nothing unless `.await`ed or `poll`ed"]
pub struct WatchChangedAnd<'r, 'a, T, F, M: ScopedRawMutex> {
    receiver: &'r mut Receiver<'a, T, M>,
    pred: F,
    #[pin]
    wait: Wait<'a, M>,
}

impl<'r, 'a, T: Clone, F: FnMut(&T) -> bool, M: ScopedRawMutex> WatchChangedAnd<'r, 'a, T, F, M> {
    pub(crate) fn new(receiver: &'r mut Receiver<'a, T, M>, pred: F) -> Self {
        let wait = receiver.watch.queue.wait();
        Self {
            receiver,
            pred,
            wait,
        }
    }
}

impl<'r, 'a, T: Clone, F: FnMut(&T) -> bool, M: ScopedRawMutex> Future
    for WatchChangedAnd<'r, 'a, T, F, M>
{
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().project();
        poll_receiver(this.wait, cx, &this.receiver.watch.queue, || {
            this.receiver.try_changed_and(&mut *this.pred)
        })
    }
}

/// Future that resolves with the current value, waiting until one is present.
///
/// Obtained by calling [`Receiver::get`].
#[pin_project]
#[must_use = "futures do nothing unless `.await`ed or `poll`ed"]
pub struct WatchGet<'r, 'a, T, M: ScopedRawMutex> {
    receiver: &'r mut Receiver<'a, T, M>,
    #[pin]
    wait: Wait<'a, M>,
}

impl<'r, 'a, T: Clone, M: ScopedRawMutex> WatchGet<'r, 'a, T, M> {
    pub(crate) fn new(receiver: &'r mut Receiver<'a, T, M>) -> Self {
        let wait = receiver.watch.queue.wait();
        Self { receiver, wait }
    }
}

impl<'r, 'a, T: Clone, M: ScopedRawMutex> Future for WatchGet<'r, 'a, T, M> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().project();
        poll_receiver(this.wait, cx, &this.receiver.watch.queue, || {
            this.receiver.try_get()
        })
    }
}

/// Future that resolves with the current value once it satisfies a predicate.
///
/// Obtained by calling [`Receiver::get_and`].
#[pin_project]
#[must_use = "futures do nothing unless `.await`ed or `poll`ed"]
pub struct WatchGetAnd<'r, 'a, T, F, M: ScopedRawMutex> {
    receiver: &'r mut Receiver<'a, T, M>,
    pred: F,
    #[pin]
    wait: Wait<'a, M>,
}

impl<'r, 'a, T: Clone, F: FnMut(&T) -> bool, M: ScopedRawMutex> WatchGetAnd<'r, 'a, T, F, M> {
    pub(crate) fn new(receiver: &'r mut Receiver<'a, T, M>, pred: F) -> Self {
        let wait = receiver.watch.queue.wait();
        Self {
            receiver,
            pred,
            wait,
        }
    }
}

impl<'r, 'a, T: Clone, F: FnMut(&T) -> bool, M: ScopedRawMutex> Future
    for WatchGetAnd<'r, 'a, T, F, M>
{
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().project();
        poll_receiver(this.wait, cx, &this.receiver.watch.queue, || {
            this.receiver.try_get_and(&mut *this.pred)
        })
    }
}

/// A handle that allows sending values into a [`Watch`].
pub struct Sender<'a, T, M: ScopedRawMutex> {
    watch: &'a Watch<T, M>,
}

impl<T: Clone, M: ScopedRawMutex> Sender<'_, T, M> {
    /// Sends a new value, overwriting the previous one, and wakes all waiting receivers.
    ///
    /// See [`Watch::send`] for details.
    pub fn send(&self, value: T) {
        self.watch.send(value);
    }

    /// Modifies the current value in-place and wakes all waiting receivers.
    ///
    /// See [`Watch::modify`] for details.
    pub fn modify(&self, value: impl FnOnce(&mut T)) {
        self.watch.modify(value);
    }
}

#[cfg(test)]
mod tests {
    use core::{future::Future, task::Poll};

    use futures::task::SpawnExt;

    use crate::test_util::{local_pool, noop_context, yield_now};
    use maitake_sync::blocking::DefaultMutex as M;

    use super::*;

    static TEST_NUMBERS: &[i32] = &[1, 3, 3, 7];

    #[test]
    fn test_async_changed_roundtrip() {
        static WATCH: Watch<i32, M> = Watch::new();
        let mut spawner = local_pool();
        spawner
            .spawner()
            .spawn(async {
                let mut receiver = WATCH.receiver();

                for expected in TEST_NUMBERS {
                    assert_eq!(receiver.changed().await, *expected);
                    yield_now(5).await;
                }
            })
            .unwrap();

        spawner
            .spawner()
            .spawn(async {
                let sender = WATCH.sender();

                for number in TEST_NUMBERS {
                    sender.send(*number);
                    yield_now(10).await;
                }
            })
            .unwrap();

        spawner.run();
    }

    #[test]
    fn test_async_changed_multiple_receivers() {
        static WATCH: Watch<i32, M> = Watch::new();
        let mut spawner = local_pool();
        for _ in 0..10 {
            spawner
                .spawner()
                .spawn(async {
                    let mut receiver = WATCH.receiver();

                    for expected in TEST_NUMBERS {
                        assert_eq!(receiver.changed().await, *expected);
                        yield_now(5).await;
                    }
                })
                .unwrap();
        }

        spawner
            .spawner()
            .spawn(async {
                let sender = WATCH.sender();

                for number in TEST_NUMBERS {
                    sender.send(*number);
                    yield_now(10).await;
                }
            })
            .unwrap();

        spawner.run();
    }

    #[test]
    fn test_async_get_repeats_latest_value() {
        static WATCH: Watch<i32, M> = Watch::new();
        let mut spawner = local_pool();
        WATCH.sender().send(10);
        spawner
            .spawner()
            .spawn(async {
                let mut receiver = WATCH.receiver();

                for _ in 0..5 {
                    assert_eq!(receiver.get().await, 10);
                }

                for _ in 0..5 {
                    assert_eq!(receiver.get().await, 10);
                    yield_now(10).await
                }
            })
            .unwrap();

        spawner.run();
    }

    #[test]
    fn test_try_apis_semantics() {
        static WATCH: Watch<i32, M> = Watch::new();

        let sender = WATCH.sender();
        let mut receiver = WATCH.receiver();

        assert_eq!(receiver.try_changed(), None);
        assert_eq!(receiver.try_get(), None);

        sender.send(10);

        assert_eq!(receiver.try_changed(), Some(10));
        assert_eq!(receiver.try_changed(), None);
        assert_eq!(receiver.try_get(), Some(10));

        sender.send(20);

        assert_eq!(receiver.try_get(), Some(20));
        assert_eq!(receiver.try_changed(), None);

        sender.send(30);

        assert_eq!(receiver.try_get_and(|v| v > &25), Some(30));
        assert_eq!(receiver.try_get_and(|v| v > &35), None);
        assert_eq!(receiver.try_get_and(|v| v > &25), Some(30));

        sender.send(40);

        assert_eq!(receiver.try_changed_and(|v| v > &25), Some(40));

        sender.send(50);
        assert_eq!(receiver.try_changed_and(|v| v > &60), None);
        assert_eq!(receiver.try_changed_and(|v| v > &25), Some(50));
    }

    #[test]
    fn test_message_index_wraparound() {
        static WATCH: Watch<i32, M> = Watch::new();

        let sender = WATCH.sender();
        let mut receiver = WATCH.receiver();

        sender.send(10);
        WATCH.state.with_lock(|inner| inner.index = usize::MAX - 5);
        assert_eq!(receiver.try_changed(), Some(10));

        for i in 0..10 {
            sender.send(i);
            assert_eq!(receiver.try_changed(), Some(i));
        }
    }

    #[test]
    fn test_new_receiver_only_observes_future_changes() {
        static WATCH: Watch<i32, M> = Watch::new();

        WATCH.send(1);
        let mut receiver = WATCH.receiver();

        assert_eq!(receiver.try_changed(), None);
        assert_eq!(receiver.try_get(), Some(1));

        WATCH.send(2);
        assert_eq!(receiver.try_changed(), Some(2));
    }

    #[test]
    fn test_modify_without_value_is_noop() {
        static WATCH: Watch<i32, M> = Watch::new();
        WATCH.modify(|v| *v = 99);
        assert_eq!(WATCH.try_get(), None);
        WATCH.send(10);
        WATCH.modify(|v| *v += 5);
        assert_eq!(WATCH.try_get(), Some(15));
        let sender = WATCH.sender();
        sender.modify(|v| *v += 2);
        assert_eq!(WATCH.try_get(), Some(17));
    }

    #[test]
    fn test_changed_and_get_and_filters() {
        static WATCH: Watch<i32, M> = Watch::new();
        let mut spawner = local_pool();

        spawner
            .spawner()
            .spawn(async {
                let mut receiver = WATCH.receiver();
                // Watch receivers observe the latest value and can coalesce intermediate sends.
                assert_eq!(receiver.changed_and(|v| *v > 10).await, 12);
                assert_eq!(receiver.get_and(|v| *v % 2 == 0).await, 12);
            })
            .unwrap();

        spawner
            .spawner()
            .spawn(async {
                let sender = WATCH.sender();
                sender.send(5);
                sender.send(11);
                sender.send(12);
            })
            .unwrap();

        spawner.run();
    }

    #[test]
    fn test_default_and_top_level_accessors() {
        let watch: Watch<i32, M> = Watch::default();
        assert_eq!(watch.try_get(), None);
        assert_eq!(watch.is(&1), false);

        watch.send(3);
        assert_eq!(watch.is(&3), true);
        assert_eq!(watch.try_get_and(|v| *v > 2), Some(3));
        assert_eq!(watch.try_get_and(|v| *v > 5), None);
    }

    #[test]
    fn test_get_future_spurious_wake_re_registers() {
        use core::pin::pin;
        static WATCH: Watch<i32, M> = Watch::new();
        let mut receiver = WATCH.receiver();

        let get_fut = receiver.get();
        let mut get_fut = pin!(get_fut);

        let mut cx = noop_context();

        assert_eq!(get_fut.as_mut().poll(&mut cx), Poll::Pending);
        WATCH.queue.wake_all();
        assert_eq!(get_fut.as_mut().poll(&mut cx), Poll::Pending);
        WATCH.send(21);
        assert_eq!(get_fut.as_mut().poll(&mut cx), Poll::Ready(21));
    }
}
