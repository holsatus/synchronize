//! A bounded MPSC channel for passing values between tasks.
//!
//! A [`Channel`] holds up to `N` values in a FIFO queue. Senders wait while the
//! buffer is full; receivers wait while the buffer is empty.

use core::{future::Future, task::Poll};

use heapless::Deque;
use maitake_sync::wait_queue::{Wait, WaitQueue};
use mutex::{BlockingMutex, ConstInit, ScopedRawMutex};
use pin_project::pin_project;

/// A bounded MPSC channel for passing values between tasks.
///
/// The channel holds up to `N` values in a FIFO queue. Senders wait while
/// the buffer is full; receivers wait while the buffer is empty.
pub struct Channel<T, M: ScopedRawMutex, const N: usize> {
    state: BlockingMutex<M, Deque<T, N>>,
    send_queue: WaitQueue<M>,
    recv_queue: WaitQueue<M>,
}

/// Future that resolves once a value has been successfully sent into a [`Channel`].
///
/// Obtained by calling [`Channel::send`] or [`Sender::send`].
#[pin_project]
#[must_use = "futures do nothing unless `.await`ed or `poll`ed"]
pub struct ChannelSend<'a, T, M: ScopedRawMutex, const N: usize> {
    channel: &'a Channel<T, M, N>,
    value: Option<T>,
    #[pin]
    wait: Wait<'a, M>,
}

impl<'a, T, const N: usize, M: ScopedRawMutex> ChannelSend<'a, T, M, N> {
    pub(crate) fn new(channel: &'a Channel<T, M, N>, value: T) -> Self {
        ChannelSend {
            channel,
            value: Some(value),
            wait: channel.send_queue.wait(),
        }
    }
}

impl<'a, T, const N: usize, M: ScopedRawMutex> Future for ChannelSend<'a, T, M, N> {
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
        match this.channel.try_send(value) {
            Ok(()) => return Poll::Ready(()),
            Err(value) => *this.value = Some(value),
        }

        // If we were registered in the queue, return pending
        if poll_result.is_pending() {
            return Poll::Pending;
        }

        // Otherwise re-register and re-poll the future
        this.wait.as_mut().set(this.channel.send_queue.wait());
        Self::poll(self, cx)
    }
}

/// Future that resolves once a value has been successfully received from a [`Channel`].
///
/// Obtained by calling [`Channel::receive`] or [`Receiver::receive`].
#[pin_project::pin_project]
#[must_use = "futures do nothing unless `.await`ed or `poll`ed"]
pub struct ChannelReceive<'a, T, M: ScopedRawMutex, const N: usize> {
    channel: &'a Channel<T, M, N>,
    #[pin]
    wait: Wait<'a, M>,
}

impl<'a, T, M: ScopedRawMutex, const N: usize> ChannelReceive<'a, T, M, N> {
    pub(crate) fn new(channel: &'a Channel<T, M, N>) -> Self {
        ChannelReceive {
            channel,
            wait: channel.recv_queue.wait(),
        }
    }
}

impl<'a, T, M: ScopedRawMutex, const N: usize> Future for ChannelReceive<'a, T, M, N> {
    type Output = T;

    fn poll(
        mut self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> Poll<Self::Output> {
        let mut this = self.as_mut().project();

        // Register interest by polling the current Waiter.
        let poll_result = this.wait.as_mut().poll(cx);

        // Try to receive and return a value
        if let Some(value) = this.channel.try_receive() {
            return Poll::Ready(value);
        }

        // If we were registered in the queue, return pending
        if poll_result.is_pending() {
            return Poll::Pending;
        }

        // Otherwise re-register and re-poll the future
        this.wait.as_mut().set(this.channel.recv_queue.wait());
        Self::poll(self, cx)
    }
}

impl<T, M: ScopedRawMutex + ConstInit, const N: usize> Default for Channel<T, M, N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T, M: ScopedRawMutex, const N: usize> Channel<T, M, N> {
    /// Creates a new, empty `Channel`.
    pub const fn new() -> Self
    where
        M: ConstInit,
    {
        Self {
            state: BlockingMutex::new(Deque::new()),
            recv_queue: WaitQueue::new_with_raw_mutex(M::INIT),
            send_queue: WaitQueue::new_with_raw_mutex(M::INIT),
        }
    }

    /// Returns a [`Sender`] handle to this channel.
    pub const fn sender(&self) -> Sender<'_, T, N, M> {
        Sender { inner: self }
    }

    /// Returns a [`Receiver`] handle to this channel.
    pub const fn receiver(&self) -> Receiver<'_, T, N, M> {
        Receiver { inner: self }
    }

    /// Attempts to send a value into the channel without blocking.
    ///
    /// Returns `Ok(())` if the buffer had space and the value was enqueued, or
    /// `Err(value)` if the buffer is full.
    pub fn try_send(&self, value: T) -> Result<(), T> {
        let res = self.state.with_lock(|deque| deque.push_back(value));

        if res.is_ok() {
            self.recv_queue.wake();
        }

        res
    }

    /// Attempts to receive a value from the channel without blocking.
    ///
    /// Returns `Some(value)` if the buffer held a value, or `None` if the buffer is empty.
    pub fn try_receive(&self) -> Option<T> {
        let res = self.state.with_lock(|deque| deque.pop_front());

        if res.is_some() {
            self.send_queue.wake()
        }

        res
    }

    /// Returns a future that sends a value into the channel, waiting until there is space.
    pub fn send(&self, value: T) -> ChannelSend<'_, T, M, N> {
        ChannelSend::new(self, value)
    }

    /// Returns a future that receives a value from the channel, waiting until one is available.
    pub fn receive(&self) -> ChannelReceive<'_, T, M, N> {
        ChannelReceive::new(self)
    }
}

/// A handle that allows sending values into a [`Channel`].
pub struct Sender<'a, T, const N: usize, M: ScopedRawMutex> {
    inner: &'a Channel<T, M, N>,
}

impl<T, M: ScopedRawMutex, const N: usize> Sender<'_, T, N, M> {
    /// Returns a future that sends `value` into the channel, waiting until there is space.
    ///
    /// See [`Channel::send`] for details.
    pub fn send(&self, value: T) -> ChannelSend<'_, T, M, N> {
        self.inner.send(value)
    }

    /// Attempts to send a value into the channel without blocking.
    ///
    /// See [`Channel::try_send`] for details.
    pub fn try_send(&self, value: T) -> Result<(), T> {
        self.inner.try_send(value)
    }
}

/// A handle that allows receiving values from a [`Channel`].
pub struct Receiver<'a, T, const N: usize, M: ScopedRawMutex> {
    inner: &'a Channel<T, M, N>,
}

impl<T, M: ScopedRawMutex, const N: usize> Receiver<'_, T, N, M> {
    /// Returns a future that receives a value from the channel, waiting until one is available.
    ///
    /// See [`Channel::receive`] for details.
    pub fn receive(&self) -> ChannelReceive<'_, T, M, N> {
        self.inner.receive()
    }

    /// Attempts to receive a value from the channel without blocking.
    ///
    /// See [`Channel::try_receive`] for details.
    pub fn try_receive(&self) -> Option<T> {
        self.inner.try_receive()
    }
}

#[cfg(test)]
mod tests {
    use core::{future::Future, task::Poll};
    use futures::task::SpawnExt;

    use crate::test_util::{local_pool, noop_context, yield_now};

    use maitake_sync::blocking::DefaultMutex as M;

    use super::*;

    #[test]
    fn test_async_roundtrip() {
        static CHANNEL: Channel<i32, M, 5> = Channel::new();
        let mut spawner = local_pool();

        spawner
            .spawner()
            .spawn(async {
                let receiver = CHANNEL.receiver();
                for expected in [1, 2, 3, 4, 5] {
                    assert_eq!(receiver.receive().await, expected);
                }
            })
            .unwrap();

        spawner
            .spawner()
            .spawn(async {
                let sender = CHANNEL.sender();
                for num in [1, 2, 3, 4, 5] {
                    sender.send(num).await;
                }
            })
            .unwrap();

        spawner.run();
    }

    #[test]
    fn test_async_interleaved_roundtrip() {
        static CHANNEL: Channel<i32, M, 2> = Channel::new();
        let mut spawner = local_pool();

        spawner
            .spawner()
            .spawn(async {
                let receiver = CHANNEL.receiver();
                for expected in 0..10 {
                    assert_eq!(receiver.receive().await, expected);
                    yield_now(5).await;
                }
            })
            .unwrap();

        spawner
            .spawner()
            .spawn(async {
                let sender = CHANNEL.sender();
                for num in 0..10 {
                    sender.send(num).await;
                    yield_now(2).await;
                }
            })
            .unwrap();

        spawner.run();
    }

    #[test]
    fn test_async_send_waits_when_full() {
        static CHANNEL: Channel<i32, M, 2> = Channel::new();
        let mut spawner = local_pool();

        spawner
            .spawner()
            .spawn(async {
                let sender = CHANNEL.sender();
                sender.send(1).await;
                sender.send(2).await;
                sender.send(3).await;
            })
            .unwrap();

        spawner
            .spawner()
            .spawn(async {
                let receiver = CHANNEL.receiver();
                yield_now(10).await;
                assert_eq!(receiver.receive().await, 1);
                assert_eq!(receiver.receive().await, 2);
                assert_eq!(receiver.receive().await, 3);
            })
            .unwrap();

        spawner.run();
    }

    #[test]
    fn test_futures_are_idempotent_after_ready() {
        use core::pin::pin;

        static CHANNEL: Channel<i32, M, 2> = Channel::new();

        let mut cx = noop_context();

        let send_fut = CHANNEL.send(42);
        let mut send_fut = pin!(send_fut);
        assert_eq!(send_fut.as_mut().poll(&mut cx), Poll::Ready(()));
        assert_eq!(send_fut.as_mut().poll(&mut cx), Poll::Ready(()));
        let recv_fut = CHANNEL.receive();
        let mut recv_fut = pin!(recv_fut);
        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Ready(42));
    }

    #[test]
    fn test_try_send_try_receive() {
        static CHANNEL: Channel<i32, M, 2> = Channel::new();

        let sender = CHANNEL.sender();
        let receiver = CHANNEL.receiver();

        assert_eq!(receiver.try_receive(), None);
        assert_eq!(sender.try_send(10), Ok(()));
        assert_eq!(sender.try_send(11), Ok(()));
        assert_eq!(sender.try_send(12), Err(12));

        assert_eq!(receiver.try_receive(), Some(10));
        assert_eq!(receiver.try_receive(), Some(11));
        assert_eq!(receiver.try_receive(), None);
    }

    #[test]
    fn test_receive_future_transitions_from_pending_to_ready() {
        use core::pin::pin;

        static CHANNEL: Channel<i32, M, 1> = Channel::new();

        let receiver = CHANNEL.receiver();
        let sender = CHANNEL.sender();

        let mut cx = noop_context();

        let recv_fut = receiver.receive();
        let mut recv_fut = pin!(recv_fut);

        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(sender.try_send(7), Ok(()));
        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Ready(7));
    }

    #[test]
    fn test_default_constructor() {
        let channel: Channel<i32, M, 2> = Channel::default();
        let sender = channel.sender();
        let receiver = channel.receiver();
        assert_eq!(sender.try_send(1), Ok(()));
        assert_eq!(receiver.try_receive(), Some(1));
    }

    #[test]
    fn test_send_future_reregisters_after_spurious_wake() {
        use core::pin::pin;

        static CHANNEL: Channel<i32, M, 1> = Channel::new();

        let sender = CHANNEL.sender();
        let receiver = CHANNEL.receiver();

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
        use core::pin::pin;

        static CHANNEL: Channel<i32, M, 1> = Channel::new();

        let sender = CHANNEL.sender();
        let receiver = CHANNEL.receiver();

        let recv_fut = receiver.receive();
        let mut recv_fut = pin!(recv_fut);

        let mut cx = noop_context();

        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(sender.try_send(5), Ok(()));
        assert_eq!(receiver.try_receive(), Some(5));
        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Pending);

        assert_eq!(sender.try_send(6), Ok(()));
        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Ready(6));
    }
}
