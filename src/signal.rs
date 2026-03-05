//! A single-element channel for passing values between tasks.
//!
//! A [`Signal`] can hold at most one value at a time. Senders wait while the slot is
//! occupied; receivers wait while the slot is empty.

use core::task::Poll;

use maitake_sync::wait_queue::{Wait, WaitQueue};
use mutex::{BlockingMutex, ConstInit, ScopedRawMutex};
use pin_project::pin_project;

/// A single-element channel for passing values between tasks.
///
/// A `Signal` can hold at most one value at a time. Senders wait while the slot is
/// occupied; receivers wait while the slot is empty.
pub struct Signal<T, M: ScopedRawMutex> {
    state: BlockingMutex<M, Option<T>>,
    send_queue: WaitQueue<M>,
    recv_queue: WaitQueue<M>,
}

/// Future that resolves once a value has been successfully sent into a [`Signal`].
///
/// Obtained by calling [`Signal::send`] or [`Sender::send`].
#[pin_project]
#[must_use = "futures do nothing unless `.await`ed or `poll`ed"]
pub struct SignalSend<'a, T, M: ScopedRawMutex> {
    signal: &'a Signal<T, M>,
    value: Option<T>,
    #[pin]
    wait: Wait<'a, M>,
}

impl<'a, T, M: ScopedRawMutex> SignalSend<'a, T, M> {
    pub(crate) fn new(signal: &'a Signal<T, M>, value: T) -> Self {
        SignalSend {
            signal: signal,
            value: Some(value),
            wait: signal.send_queue.wait(),
        }
    }
}

impl<'a, T, M: ScopedRawMutex> Future for SignalSend<'a, T, M> {
    type Output = ();

    fn poll(
        mut self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> Poll<Self::Output> {
        let mut this = self.as_mut().project();

        // Extract the value-to-send, return
        // gracefully if polling a completed future.
        let Some(value) = this.value.take() else {
            return Poll::Ready(());
        };

        // Register interest by polling the current Waiter.
        let poll_result = this.wait.as_mut().poll(cx);

        // Try to send the value, restore it on failure
        match this.signal.try_send(value) {
            Ok(()) => return Poll::Ready(()),
            Err(value) => *this.value = Some(value),
        }

        // If we were registered in the queue, return pending
        if poll_result.is_pending() {
            return Poll::Pending;
        }

        // Otherwise re-register and re-poll the future
        this.wait.as_mut().set(this.signal.send_queue.wait());
        Self::poll(self, cx)
    }
}

/// Future that resolves once a value has been successfully received from a [`Signal`].
///
/// Obtained by calling [`Signal::receive`] or [`Receiver::receive`].
#[pin_project::pin_project]
#[must_use = "futures do nothing unless `.await`ed or `poll`ed"]
pub struct SignalReceive<'a, T, M: ScopedRawMutex> {
    signal: &'a Signal<T, M>,
    #[pin]
    wait: Wait<'a, M>,
}

impl<'a, T, M: ScopedRawMutex> SignalReceive<'a, T, M> {
    pub(crate) fn new(signal: &'a Signal<T, M>) -> Self {
        SignalReceive {
            signal,
            wait: signal.recv_queue.wait(),
        }
    }
}

impl<'a, T, M: ScopedRawMutex> Future for SignalReceive<'a, T, M> {
    type Output = T;

    fn poll(
        mut self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> Poll<Self::Output> {
        let mut this = self.as_mut().project();

        // Register interest by polling the current Waiter.
        let poll_result = this.wait.as_mut().poll(cx);

        // Try to receive and return a value again
        if let Some(value) = this.signal.try_receive() {
            return Poll::Ready(value);
        }

        // If we were registered in the queue, return pending
        if poll_result.is_pending() {
            return Poll::Pending;
        }

        // Otherwise re-register and re-poll the future
        this.wait.as_mut().set(this.signal.recv_queue.wait());
        Self::poll(self, cx)
    }
}

impl<T, M: ScopedRawMutex + ConstInit> Default for Signal<T, M> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T, M: ScopedRawMutex> Signal<T, M> {
    /// Creates a new, empty `Signal`.
    pub const fn new() -> Self
    where
        M: ConstInit,
    {
        Self {
            state: BlockingMutex::new(None),
            recv_queue: WaitQueue::new_with_raw_mutex(M::INIT),
            send_queue: WaitQueue::new_with_raw_mutex(M::INIT),
        }
    }

    /// Returns a [`Sender`] handle to this signal.
    pub const fn sender(&self) -> Sender<'_, T, M> {
        Sender { inner: self }
    }

    /// Returns a [`Receiver`] handle to this signal.
    pub const fn receiver(&self) -> Receiver<'_, T, M> {
        Receiver { inner: self }
    }

    /// Attempts to send a value into the signal without blocking.
    ///
    /// Returns `Ok(())` if the signal was empty and the value was stored, or
    /// `Err(value)` if the signal already holds a value.
    pub fn try_send(&self, value: T) -> Result<(), T> {
        let res = self.state.with_lock(|option| {
            if option.is_none() {
                *option = Some(value);
                Ok(())
            } else {
                Err(value)
            }
        });

        if res.is_ok() {
            self.recv_queue.wake();
        }

        res
    }

    /// Attempts to receive a value from the signal without blocking.
    ///
    /// Returns `Some(value)` if the signal held a value, or `None` if the signal is empty.
    pub fn try_receive(&self) -> Option<T> {
        let res = self.state.with_lock(|option| option.take());

        if res.is_some() {
            self.send_queue.wake()
        }

        res
    }

    /// Returns a future that sends a value into the signal, waiting until the slot is empty.
    pub fn send(&self, value: T) -> SignalSend<'_, T, M> {
        SignalSend::new(self, value)
    }

    /// Returns a future that receives a value from the signal, waiting until a value is available.
    pub fn receive(&self) -> SignalReceive<'_, T, M> {
        SignalReceive::new(self)
    }

    /// Stores a value in the signal, overwriting any existing value.
    ///
    /// Unlike [`Signal::send`], this method never waits.
    pub fn force_send(&self, value: T) {
        self.state.with_lock(|option| *option = Some(value));
        self.recv_queue.wake();
    }
}

/// A handle that allows sending values into a [`Signal`].
pub struct Sender<'a, T, M: ScopedRawMutex> {
    inner: &'a Signal<T, M>,
}

impl<T, M: ScopedRawMutex> Sender<'_, T, M> {
    /// Returns a future that sends `value` into the signal, waiting until the slot is empty.
    ///
    /// See [`Signal::send`] for details.
    pub fn send(&self, value: T) -> SignalSend<'_, T, M> {
        self.inner.send(value)
    }

    /// Attempts to send a value into the signal without blocking.
    ///
    /// See [`Signal::try_send`] for details.
    pub fn try_send(&self, value: T) -> Result<(), T> {
        self.inner.try_send(value)
    }

    /// Stores a value in the signal, overwriting any existing value.
    ///
    /// See [`Signal::force_send`] for details.
    pub fn force_send(&self, value: T) {
        self.inner.force_send(value)
    }
}

/// A handle that allows receiving values from a [`Signal`].
pub struct Receiver<'a, T, M: ScopedRawMutex> {
    inner: &'a Signal<T, M>,
}

impl<T, M: ScopedRawMutex> Receiver<'_, T, M> {
    /// Returns a future that receives a value from the signal, waiting until a value is available.
    ///
    /// See [`Signal::receive`] for details.
    pub fn receive(&self) -> SignalReceive<'_, T, M> {
        self.inner.receive()
    }

    /// Attempts to receive a value from the signal without blocking.
    ///
    /// See [`Signal::try_receive`] for details.
    pub fn try_receive(&self) -> Option<T> {
        self.inner.try_receive()
    }
}

#[cfg(test)]
mod tests {
    use core::{future::Future, pin::pin, task::Poll};

    use futures::task::SpawnExt;

    use crate::test_util::{local_pool, noop_context, yield_now};
    use maitake_sync::blocking::DefaultMutex as M;

    use super::*;

    #[test]
    fn test_try_send_try_receive_roundtrip() {
        static SIGNAL: Signal<i32, M> = Signal::new();
        assert_eq!(SIGNAL.try_receive(), None);
        assert_eq!(SIGNAL.try_send(10), Ok(()));
        assert_eq!(SIGNAL.try_send(11), Err(11));
        assert_eq!(SIGNAL.try_receive(), Some(10));
        assert_eq!(SIGNAL.try_receive(), None);
    }

    #[test]
    fn test_force_send_overwrites_existing_value() {
        static SIGNAL: Signal<i32, M> = Signal::new();
        assert_eq!(SIGNAL.try_send(1), Ok(()));
        SIGNAL.force_send(2);
        assert_eq!(SIGNAL.try_receive(), Some(2));
        assert_eq!(SIGNAL.try_receive(), None);
    }

    #[test]
    fn test_async_send_waits_until_receive() {
        static SIGNAL: Signal<i32, M> = Signal::new();
        let mut pool = local_pool();

        pool.spawner()
            .spawn(async {
                let sender = SIGNAL.sender();
                sender.send(1).await;
                sender.send(2).await;
            })
            .unwrap();

        pool.spawner()
            .spawn(async {
                let receiver = SIGNAL.receiver();

                yield_now(1).await;
                assert_eq!(receiver.receive().await, 1);
                assert_eq!(receiver.receive().await, 2);
            })
            .unwrap();

        pool.run();
    }

    #[test]
    fn test_futures_are_idempotent_after_ready() {
        static SIGNAL: Signal<i32, M> = Signal::new();

        let mut cx = noop_context();

        let send_fut = SIGNAL.send(42);
        let mut send_fut = pin!(send_fut);

        assert_eq!(send_fut.as_mut().poll(&mut cx), Poll::Ready(()));
        assert_eq!(send_fut.as_mut().poll(&mut cx), Poll::Ready(()));

        let recv_fut = SIGNAL.receive();
        let mut recv_fut = pin!(recv_fut);

        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Ready(42));
    }

    #[test]
    fn test_default_and_handle_wrappers() {
        let signal: Signal<i32, M> = Signal::default();
        let sender = signal.sender();
        let receiver = signal.receiver();
        assert_eq!(sender.try_send(5), Ok(()));
        assert_eq!(receiver.try_receive(), Some(5));

        sender.force_send(9);
        assert_eq!(receiver.try_receive(), Some(9));
    }

    #[test]
    fn test_send_future_reregisters_after_spurious_wake() {
        static SIGNAL: Signal<i32, M> = Signal::new();

        let sender = SIGNAL.sender();
        let receiver = SIGNAL.receiver();

        assert_eq!(sender.try_send(1), Ok(()));

        let send_fut = sender.send(2);
        let mut send_fut = pin!(send_fut);

        let mut cx = noop_context();

        assert_eq!(send_fut.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(receiver.try_receive(), Some(1));
        assert_eq!(sender.try_send(3), Ok(()));
        assert_eq!(send_fut.as_mut().poll(&mut cx), Poll::Pending);

        assert_eq!(receiver.try_receive(), Some(3));
        assert_eq!(send_fut.as_mut().poll(&mut cx), Poll::Ready(()));
        assert_eq!(receiver.try_receive(), Some(2));
    }

    #[test]
    fn test_receive_future_reregisters_after_spurious_wake() {
        static SIGNAL: Signal<i32, M> = Signal::new();

        let sender = SIGNAL.sender();
        let receiver = SIGNAL.receiver();

        let recv_fut = receiver.receive();
        let mut recv_fut = pin!(recv_fut);

        let mut cx = noop_context();

        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(sender.try_send(7), Ok(()));
        assert_eq!(receiver.try_receive(), Some(7));
        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Pending);

        assert_eq!(sender.try_send(8), Ok(()));
        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Ready(8));
    }
}
