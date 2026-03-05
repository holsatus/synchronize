//! A bounded broadcast channel for delivering messages to multiple receivers.
//!
//! A [`Broadcast`] stores unread messages in a fixed-size buffer. Each [`Receiver`]
//! independently tracks which messages it has seen. Senders wait while the buffer is
//! full; `send_immediate` overwrites the oldest message instead of waiting.

use core::{future::Future, task::Poll};

use heapless::Deque;
use maitake_sync::wait_queue::{Wait, WaitQueue};
use mutex::{BlockingMutex, ConstInit, ScopedRawMutex};
use pin_project::pin_project;

/// A bounded broadcast channel for delivering messages to multiple receivers.
///
/// The channel stores up to `N` unread messages in a FIFO buffer. Each registered
/// [`Receiver`] independently receives every message. Senders wait while the buffer
/// is full; [`Broadcast::send_immediate`] overwrites the oldest message instead.
pub struct Broadcast<T, const N: usize, M: ScopedRawMutex> {
    state: BlockingMutex<M, State<T, N>>,
    recv_queue: WaitQueue<M>,
    send_queue: WaitQueue<M>,
}

impl<T: Clone, M: ScopedRawMutex + ConstInit, const N: usize> Default for Broadcast<T, N, M> {
    fn default() -> Self {
        Self::new()
    }
}

struct State<T, const N: usize> {
    deque: Deque<Entry<T>, N>,
    message_id: usize,
    recv_count: usize,
}

struct Entry<T> {
    message: T,
    unread_count: usize,
}

impl<T: Clone, M: ScopedRawMutex, const N: usize> Broadcast<T, N, M> {
    /// Creates a new, empty `Broadcast` channel.
    pub const fn new() -> Self
    where
        M: ConstInit,
    {
        Self {
            state: BlockingMutex::new(State {
                deque: Deque::new(),
                message_id: 0,
                recv_count: 0,
            }),
            recv_queue: WaitQueue::new_with_raw_mutex(M::INIT),
            send_queue: WaitQueue::new_with_raw_mutex(M::INIT),
        }
    }

    /// Returns a [`Receiver`] handle for this channel.
    ///
    /// The receiver will only observe messages sent *after* its creation. Dropping the
    /// receiver marks all its unread messages as read, potentially freeing buffer space.
    pub fn receiver(&self) -> Receiver<'_, T, N, M> {
        self.state.with_lock(|state| {
            state.recv_count += 1;
            Receiver {
                inner: self,
                message_id: state.message_id,
            }
        })
    }

    /// Returns a [`Sender`] handle for this channel.
    ///
    /// If no receivers are registered, messages sent via this handle will be discarded.
    pub fn sender(&self) -> Sender<'_, T, N, M> {
        Sender { inner: self }
    }

    /// Attempts to send a message to the channel without blocking.
    ///
    /// Returns `Ok(())` if the message was enqueued, or `Err(message)` if the buffer is full.
    /// If no receivers are registered, the message is discarded and `Ok(())` is returned.
    pub fn try_send(&self, message: T) -> Result<(), T> {
        let res = self.state.with_lock(|state| {
            if state.recv_count == 0 {
                return Ok(());
            }

            state
                .deque
                .push_back(Entry {
                    message,
                    unread_count: state.recv_count,
                })
                .map_err(|message| message.message)?;

            state.message_id = state.message_id.wrapping_add(1);

            Ok(())
        });

        if res.is_ok() {
            self.recv_queue.wake_all();
        }

        res
    }

    /// Returns a future that sends a message to the channel, waiting until there is space.
    ///
    /// If no receivers are registered, the message is discarded immediately.
    pub fn send(&self, message: T) -> BroadcastSend<'_, T, N, M> {
        BroadcastSend::new(self, message)
    }

    /// Sends a message to the channel immediately, overwriting the oldest message if the buffer is full.
    ///
    /// If no receivers are registered, the message is discarded.
    pub fn send_immediate(&self, message: T) {
        self.state.with_lock(|state| {
            // Skip sending if there is noone to receive
            if state.recv_count == 0 {
                return;
            }

            // Pop one element
            if state.deque.is_full() {
                state.deque.pop_front();
            }

            // Insert the new entry
            let result = state.deque.push_back(Entry {
                message,
                unread_count: state.recv_count,
            });

            debug_assert!(result.is_ok(), "The deque was full unexpectedly");

            state.message_id = state.message_id.wrapping_add(1);
        });

        self.recv_queue.wake_all();
    }

    /// Attempts to receive the next message for `message_id` without blocking.
    ///
    /// Returns `Some(Ok(message))` if a message is available, `Some(Err(count))`
    /// if messages were missed, or `None` if no new message is present.
    pub fn try_receive(&self, message_id: &mut usize) -> Option<Result<T, usize>> {
        self.state.with_lock(|state: &mut State<T, N>| {
            let num_unread = state.message_id.wrapping_sub(*message_id);

            let Some(msg_id_diff) = state.deque.len().checked_sub(num_unread) else {
                let lagged_by = num_unread - state.deque.len();
                *message_id = state.message_id.wrapping_sub(state.deque.len());
                return Some(Err(lagged_by));
            };

            // We have checked that the index is valid
            let entry = state.deque.iter_mut().nth(msg_id_diff)?;

            // We are reading this item, so decrement the counter
            entry.unread_count = entry.unread_count.saturating_sub(1);
            *message_id = message_id.wrapping_add(1);

            // If we are the final receiver, pop the entry and wake the sender.
            let message = if msg_id_diff == 0 && entry.unread_count == 0 {
                let entry = state.deque.pop_front()?;
                self.send_queue.wake();
                entry.message
            } else {
                entry.message.clone()
            };

            Some(Ok(message))
        })
    }

    /// Returns a future that receives the next message for `message_id`, waiting until one is available.
    pub fn receive<'a>(&'a self, msg_id: &'a mut usize) -> BroadcastReceive<'a, T, N, M> {
        BroadcastReceive::new(self, msg_id)
    }
}

/// A handle that allows sending messages into a [`Broadcast`] channel.
pub struct Sender<'a, T, const N: usize, M: ScopedRawMutex> {
    inner: &'a Broadcast<T, N, M>,
}

impl<T: Clone, M: ScopedRawMutex, const N: usize> Sender<'_, T, N, M> {
    /// Attempts to send a message to the channel without blocking.
    ///
    /// See [`Broadcast::try_send`] for details.
    pub fn try_send(&self, value: T) -> Result<(), T> {
        self.inner.try_send(value)
    }

    /// Returns a future that sends a message to the channel, waiting until there is space.
    ///
    /// See [`Broadcast::send`] for details.
    pub fn send(&self, value: T) -> BroadcastSend<'_, T, N, M> {
        self.inner.send(value)
    }

    /// Sends a message to the channel immediately, overwriting the oldest message if the buffer is full.
    ///
    /// See [`Broadcast::send_immediate`] for details.
    pub fn send_immediate(&self, value: T) {
        self.inner.send_immediate(value);
    }
}

/// A handle that allows receiving messages from a [`Broadcast`] channel.
///
/// Each `Receiver` independently tracks which message it has most recently seen.
/// Only messages sent *after* the receiver was created will be received.
pub struct Receiver<'a, T: Clone, const N: usize, M: ScopedRawMutex> {
    message_id: usize,
    inner: &'a Broadcast<T, N, M>,
}

impl<T: Clone, M: ScopedRawMutex, const N: usize> Receiver<'_, T, N, M> {
    /// Attempts to receive the next message without blocking.
    ///
    /// Returns `Some(Ok(message))` if a message is available, `Some(Err(count))` if
    /// messages were missed or `None` if no new message is available.
    pub fn try_receive(&mut self) -> Option<Result<T, usize>> {
        self.inner.try_receive(&mut self.message_id)
    }

    /// Returns a future that receives the next message, waiting until one is available.
    ///
    /// Returns `Ok(message)` on success or `Err(count)` if messages were missed.
    pub fn receive(&mut self) -> BroadcastReceive<'_, T, N, M> {
        self.inner.receive(&mut self.message_id)
    }
}

impl<T: Clone, M: ScopedRawMutex, const N: usize> Drop for Receiver<'_, T, N, M> {
    fn drop(&mut self) {
        let mut popped_entries = 0;
        self.inner.state.with_lock(|state| {
            state.recv_count = state.recv_count.saturating_sub(1);

            // Figure out how many messages are unread by this reader
            let num_unread = state.message_id.wrapping_sub(self.message_id);
            let num_read = state.deque.len().saturating_sub(num_unread);

            // Decrement the count of all unread messages
            for entry in state.deque.iter_mut().skip(num_read) {
                entry.unread_count = entry.unread_count.saturating_sub(1);
            }

            // Pop all messages which are no longer unread
            while let Some(message) = state.deque.front()
                && message.unread_count == 0
            {
                state.deque.pop_front();
                popped_entries += 1;
            }
        });

        // Wake that same number of senders
        for _ in 0..popped_entries {
            self.inner.send_queue.wake();
        }
    }
}

/// Future that resolves once a message has been successfully sent into a [`Broadcast`] channel.
///
/// Obtained by calling [`Broadcast::send`] or [`Sender::send`].
#[pin_project]
#[must_use = "futures do nothing unless `.await`ed or `poll`ed"]
pub struct BroadcastSend<'a, T, const N: usize, M: ScopedRawMutex> {
    broadcast: &'a Broadcast<T, N, M>,
    value: Option<T>,
    #[pin]
    wait: Wait<'a, M>,
}

impl<'a, T: Clone, const N: usize, M: ScopedRawMutex> BroadcastSend<'a, T, N, M> {
    pub(crate) fn new(broadcast: &'a Broadcast<T, N, M>, value: T) -> Self {
        BroadcastSend {
            broadcast,
            value: Some(value),
            wait: broadcast.send_queue.wait(),
        }
    }
}

impl<'a, T: Clone, const N: usize, M: ScopedRawMutex> Future for BroadcastSend<'a, T, N, M> {
    type Output = ();

    fn poll(
        mut self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> Poll<Self::Output> {
        let mut this = self.as_mut().project();

        let Some(value) = this.value.take() else {
            return Poll::Ready(());
        };

        let poll_result = this.wait.as_mut().poll(cx);

        match this.broadcast.try_send(value) {
            Ok(()) => return Poll::Ready(()),
            Err(value) => *this.value = Some(value),
        }

        if poll_result.is_pending() {
            return Poll::Pending;
        }

        this.wait.as_mut().set(this.broadcast.send_queue.wait());
        Self::poll(self, cx)
    }
}

/// Future that resolves with the next message available to a [`Receiver`].
///
/// Obtained by calling [`Broadcast::receive`] or [`Receiver::receive`].
/// Returns `Err(count)` if some number of messages were missed.
#[pin_project]
#[must_use = "futures do nothing unless `.await`ed or `poll`ed"]
pub struct BroadcastReceive<'a, T, const N: usize, M: ScopedRawMutex> {
    broadcast: &'a Broadcast<T, N, M>,
    msg_id: &'a mut usize,
    #[pin]
    wait: Wait<'a, M>,
}

impl<'a, T: Clone, const N: usize, M: ScopedRawMutex> BroadcastReceive<'a, T, N, M> {
    pub(crate) fn new(broadcast: &'a Broadcast<T, N, M>, msg_id: &'a mut usize) -> Self {
        BroadcastReceive {
            broadcast,
            wait: broadcast.recv_queue.wait(),
            msg_id,
        }
    }
}

impl<'a, T: Clone, const N: usize, M: ScopedRawMutex> Future for BroadcastReceive<'a, T, N, M> {
    type Output = Result<T, usize>;

    fn poll(
        mut self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> Poll<Self::Output> {
        let mut this = self.as_mut().project();

        if let Some(value) = this.broadcast.try_receive(this.msg_id) {
            return Poll::Ready(value);
        }

        if this.wait.as_mut().poll(cx).is_pending() {
            return Poll::Pending;
        }

        this.wait.as_mut().set(this.broadcast.recv_queue.wait());
        Self::poll(self, cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{local_pool, noop_context};
    use futures::task::SpawnExt;

    use maitake_sync::blocking::DefaultMutex as M;

    fn assert_queue_len<T: Clone, const N: usize>(
        broadcast: &Broadcast<T, N, M>,
        expected_len: usize,
    ) {
        broadcast.state.with_lock(|state| {
            assert_eq!(state.deque.len(), expected_len);
        });
    }

    fn assert_unread_counts<T: Clone, const N: usize>(
        broadcast: &Broadcast<T, N, M>,
        expected: &[usize],
    ) {
        broadcast.state.with_lock(|state| {
            let actual: heapless::Vec<usize, N> =
                state.deque.iter().map(|entry| entry.unread_count).collect();
            assert_eq!(actual.as_slice(), expected);
        });
    }

    #[test]
    fn test_try_send_try_receive_roundtrip() {
        #[derive(Clone)]
        struct Message;

        static BROADCAST: Broadcast<Message, 2, M> = Broadcast::new();

        let mut rcv = BROADCAST.receiver();

        let snd = BROADCAST.sender();

        for _ in 0..4 {
            assert!(rcv.try_receive().is_none());

            assert!(snd.try_send(Message).is_ok());
            assert!(snd.try_send(Message).is_ok());
            assert!(snd.try_send(Message).is_err());

            assert!(rcv.try_receive().is_some());
            assert!(rcv.try_receive().is_some());
        }
    }

    #[test]
    fn test_send_immediate_lagged() {
        #[derive(Clone, PartialEq, Debug)]
        struct Message;

        static BROADCAST: Broadcast<Message, 2, M> = Broadcast::new();

        let mut rcv = BROADCAST.receiver();

        let snd = BROADCAST.sender();

        for i in 1..5 {
            assert!(snd.try_send(Message).is_ok());
            assert!(snd.try_send(Message).is_ok());
            assert!(snd.try_send(Message).is_err());
            for _ in 0..i {
                snd.send_immediate(Message);
            }

            assert_eq!(rcv.try_receive(), Some(Err(i)));
            assert_eq!(rcv.try_receive(), Some(Ok(Message)));
            assert_eq!(rcv.try_receive(), Some(Ok(Message)));
            assert_eq!(rcv.try_receive(), None);
        }
    }

    #[test]
    fn test_drop_receiver_unblocks_sender_capacity() {
        #[derive(Clone, PartialEq, Debug)]
        struct Message(u8);

        static BROADCAST: Broadcast<Message, 2, M> = Broadcast::new();

        let snd = BROADCAST.sender();

        for _ in 0..4 {
            let mut rcv = BROADCAST.receiver();

            assert!(snd.try_send(Message(0)).is_ok());
            assert!(snd.try_send(Message(1)).is_ok());
            assert!(snd.try_send(Message(2)).is_err());
            snd.send_immediate(Message(2));

            assert_eq!(rcv.try_receive(), Some(Err(1)));
            assert_eq!(rcv.try_receive(), Some(Ok(Message(1))));

            assert!(snd.try_send(Message(3)).is_ok());
            assert!(snd.try_send(Message(4)).is_err());

            drop(rcv);
        }
    }

    #[test]
    fn test_multi_receivers() {
        #[derive(Clone, PartialEq, Debug)]
        struct Message(u8);

        static BROADCAST: Broadcast<Message, 2, M> = Broadcast::new();

        let snd = BROADCAST.sender();
        let mut rcv1 = BROADCAST.receiver();
        let mut rcv2 = BROADCAST.receiver();

        for _ in 0..4 {
            assert!(snd.try_send(Message(0)).is_ok());
            assert!(snd.try_send(Message(1)).is_ok());
            assert!(snd.try_send(Message(2)).is_err());

            assert_eq!(rcv1.try_receive(), Some(Ok(Message(0))));
            assert_eq!(rcv1.try_receive(), Some(Ok(Message(1))));

            assert!(snd.try_send(Message(2)).is_err());

            assert_eq!(rcv2.try_receive(), Some(Ok(Message(0))));

            assert!(snd.try_send(Message(2)).is_ok());
            assert!(snd.try_send(Message(3)).is_err());

            assert_eq!(rcv1.try_receive(), Some(Ok(Message(2))));

            assert_eq!(rcv2.try_receive(), Some(Ok(Message(1))));
            assert_eq!(rcv2.try_receive(), Some(Ok(Message(2))));
        }
    }

    #[test]
    fn test_dropping_secondary_receiver_frees_capacity() {
        #[derive(Clone, PartialEq, Debug)]
        struct Message(u8);

        static BROADCAST: Broadcast<Message, 2, M> = Broadcast::new();

        let snd = BROADCAST.sender();
        let mut rcv1 = BROADCAST.receiver();

        for _ in 0..4 {
            let rcv2 = BROADCAST.receiver();

            assert!(snd.try_send(Message(0)).is_ok());
            assert!(snd.try_send(Message(1)).is_ok());
            assert!(snd.try_send(Message(2)).is_err());

            assert_eq!(rcv1.try_receive(), Some(Ok(Message(0))));
            assert_eq!(rcv1.try_receive(), Some(Ok(Message(1))));

            assert!(snd.try_send(Message(2)).is_err());
            drop(rcv2);
            assert!(snd.try_send(Message(2)).is_ok());
            assert!(snd.try_send(Message(3)).is_ok());
            assert!(snd.try_send(Message(4)).is_err());

            assert_eq!(rcv1.try_receive(), Some(Ok(Message(2))));
            assert_eq!(rcv1.try_receive(), Some(Ok(Message(3))));
            assert_eq!(rcv1.try_receive(), None);
        }
    }

    #[test]
    fn test_async_roundtrip() {
        let mut spawner = local_pool();

        #[derive(Clone, Debug, PartialEq)]
        struct Message(u8);

        static BROADCAST: Broadcast<Message, 2, M> = Broadcast::new();

        let mut rcv = BROADCAST.receiver();

        spawner
            .spawner()
            .spawn(async move {
                let snd = BROADCAST.sender();

                for i in 0..10 {
                    snd.send(Message(i)).await;
                }
            })
            .unwrap();

        spawner
            .spawner()
            .spawn(async move {
                for i in 0..10 {
                    let message = rcv.receive().await;
                    assert_eq!(message, Ok(Message(i)));
                }
            })
            .unwrap();

        spawner.run();
    }

    #[test]
    fn test_drop_lagged_receiver_internal_state() {
        static BROADCAST: Broadcast<char, 2, M> = Broadcast::new();

        let snd = BROADCAST.sender();
        let mut rcv1 = BROADCAST.receiver();
        let mut rcv2 = BROADCAST.receiver();

        assert!(snd.try_send('a').is_ok());
        assert!(snd.try_send('b').is_ok());

        assert_eq!(rcv1.try_receive(), Some(Ok('a')));
        assert_eq!(rcv1.try_receive(), Some(Ok('b')));

        assert_queue_len(&BROADCAST, 2);
        assert_unread_counts(&BROADCAST, &[1, 1]);
        snd.send_immediate('c');
        BROADCAST.state.with_lock(|state| {
            assert_eq!(state.deque.len(), 2);
            assert_eq!(state.deque.iter().nth(0).unwrap().message, 'b');
            assert_eq!(state.deque.iter().nth(1).unwrap().message, 'c');
        });
        assert_unread_counts(&BROADCAST, &[1, 2]);

        assert_eq!(rcv2.try_receive(), Some(Err(1)));
        drop(rcv2);
        BROADCAST.state.with_lock(|state| {
            assert_eq!(state.deque.len(), 1);
            assert_eq!(state.deque.iter().nth(0).unwrap().message, 'c');
        });
        assert_unread_counts(&BROADCAST, &[1]);

        assert_eq!(rcv1.try_receive(), Some(Ok('c')));

        assert_queue_len(&BROADCAST, 0);
    }

    #[test]
    fn test_drop_various_receiver_states() {
        static BROADCAST: Broadcast<char, 4, M> = Broadcast::new();

        let snd = BROADCAST.sender();

        let rcv_lagged_unaware = BROADCAST.receiver();
        let mut rcv_lagged_aware = BROADCAST.receiver();
        let mut rcv_partially_read = BROADCAST.receiver();
        let mut rcv_up_to_date = BROADCAST.receiver();
        let mut rcv_active = BROADCAST.receiver();

        snd.send_immediate('a');
        snd.send_immediate('b');
        snd.send_immediate('c');
        snd.send_immediate('d');
        snd.send_immediate('e');
        snd.send_immediate('f');

        assert_eq!(rcv_lagged_aware.try_receive(), Some(Err(2)));

        assert_eq!(rcv_partially_read.try_receive(), Some(Err(2)));
        assert_eq!(rcv_partially_read.try_receive(), Some(Ok('c')));
        assert_eq!(rcv_partially_read.try_receive(), Some(Ok('d')));

        assert_eq!(rcv_up_to_date.try_receive(), Some(Err(2)));
        assert_eq!(rcv_up_to_date.try_receive(), Some(Ok('c')));
        assert_eq!(rcv_up_to_date.try_receive(), Some(Ok('d')));
        assert_eq!(rcv_up_to_date.try_receive(), Some(Ok('e')));
        assert_eq!(rcv_up_to_date.try_receive(), Some(Ok('f')));

        assert_queue_len(&BROADCAST, 4);
        assert_unread_counts(&BROADCAST, &[3, 3, 4, 4]);

        drop(rcv_lagged_unaware);
        assert_unread_counts(&BROADCAST, &[2, 2, 3, 3]);

        drop(rcv_lagged_aware);
        assert_unread_counts(&BROADCAST, &[1, 1, 2, 2]);

        drop(rcv_partially_read);
        assert_unread_counts(&BROADCAST, &[1, 1, 1, 1]);

        drop(rcv_up_to_date);
        assert_queue_len(&BROADCAST, 4);
        assert_unread_counts(&BROADCAST, &[1, 1, 1, 1]);

        assert_eq!(rcv_active.try_receive(), Some(Err(2)));
        assert_eq!(rcv_active.try_receive(), Some(Ok('c')));
        assert_eq!(rcv_active.try_receive(), Some(Ok('d')));
        assert_eq!(rcv_active.try_receive(), Some(Ok('e')));
        assert_eq!(rcv_active.try_receive(), Some(Ok('f')));

        assert_queue_len(&BROADCAST, 0);
    }

    #[test]
    fn test_message_id_wrapping() {
        static BROADCAST: Broadcast<char, 2, M> = Broadcast::new();

        let snd = BROADCAST.sender();
        let mut rcv1 = BROADCAST.receiver();
        let mut rcv2 = BROADCAST.receiver();

        BROADCAST.state.with_lock(|state| {
            state.message_id = usize::MAX - 1;
        });
        rcv1.message_id = usize::MAX - 1;
        rcv2.message_id = usize::MAX - 1;

        assert!(snd.try_send('a').is_ok());
        assert!(snd.try_send('b').is_ok());

        assert_eq!(rcv1.try_receive(), Some(Ok('a')));
        assert_eq!(rcv1.try_receive(), Some(Ok('b')));

        snd.send_immediate('c');
        assert_eq!(rcv2.try_receive(), Some(Err(1)));
        assert_eq!(rcv2.try_receive(), Some(Ok('b')));
        assert_eq!(rcv2.try_receive(), Some(Ok('c')));
        assert_eq!(rcv2.try_receive(), None);
    }

    #[test]
    fn test_try_send_with_no_receivers_discards_messages() {
        #[derive(Clone, Debug, PartialEq)]
        struct Message(u8);

        static BROADCAST: Broadcast<Message, 2, M> = Broadcast::new();

        let snd = BROADCAST.sender();

        assert!(snd.try_send(Message(1)).is_ok());
        assert!(snd.try_send(Message(2)).is_ok());
        assert!(snd.try_send(Message(3)).is_ok());

        let mut rcv = BROADCAST.receiver();
        assert_eq!(rcv.try_receive(), None);

        assert!(snd.try_send(Message(4)).is_ok());
        assert_eq!(rcv.try_receive(), Some(Ok(Message(4))));
    }

    #[test]
    fn test_new_receiver_does_not_receive_old_messages() {
        #[derive(Clone, Debug, PartialEq)]
        struct Message(u8);

        static BROADCAST: Broadcast<Message, 4, M> = Broadcast::new();

        let snd = BROADCAST.sender();
        let mut first = BROADCAST.receiver();

        assert!(snd.try_send(Message(1)).is_ok());
        assert!(snd.try_send(Message(2)).is_ok());
        assert_eq!(first.try_receive(), Some(Ok(Message(1))));

        let mut second = BROADCAST.receiver();
        assert_eq!(second.try_receive(), None);

        assert!(snd.try_send(Message(3)).is_ok());
        assert_eq!(first.try_receive(), Some(Ok(Message(2))));
        assert_eq!(first.try_receive(), Some(Ok(Message(3))));
        assert_eq!(second.try_receive(), Some(Ok(Message(3))));
    }

    #[test]
    fn test_default_constructor() {
        let broadcast: Broadcast<u8, 2, M> = Broadcast::default();
        let sender = broadcast.sender();
        let mut receiver = broadcast.receiver();

        assert_eq!(sender.try_send(1), Ok(()));
        assert_eq!(receiver.try_receive(), Some(Ok(1)));
    }

    #[test]
    fn test_send_immediate_without_receivers_discards() {
        let broadcast: Broadcast<u8, 2, M> = Broadcast::new();
        let sender = broadcast.sender();

        sender.send_immediate(1);
        sender.send_immediate(2);

        let mut receiver = broadcast.receiver();
        assert_eq!(receiver.try_receive(), None);
    }

    #[test]
    fn test_futures_are_idempotent_after_ready() {
        use core::pin::pin;
        use core::task::Poll;
        static BROADCAST: Broadcast<u8, 2, M> = Broadcast::new();
        let mut receiver = BROADCAST.receiver();

        let mut cx = noop_context();

        let send_fut = BROADCAST.send(7);
        let mut send_fut = pin!(send_fut);
        assert_eq!(send_fut.as_mut().poll(&mut cx), Poll::Ready(()));
        assert_eq!(send_fut.as_mut().poll(&mut cx), Poll::Ready(()));

        let recv_fut = receiver.receive();
        let mut recv_fut = pin!(recv_fut);
        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Ready(Ok(7)));
    }

    #[test]
    fn test_send_future_reregisters_after_spurious_wake() {
        use core::pin::pin;
        use core::task::Poll;
        static BROADCAST: Broadcast<u8, 1, M> = Broadcast::new();

        let sender = BROADCAST.sender();
        let mut receiver = BROADCAST.receiver();

        assert_eq!(sender.try_send(1), Ok(()));

        let send_fut = sender.send(2);
        let mut send_fut = pin!(send_fut);

        let mut cx = noop_context();

        assert_eq!(send_fut.as_mut().poll(&mut cx), Poll::Pending);
        BROADCAST.send_queue.wake_all();
        assert_eq!(send_fut.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(receiver.try_receive(), Some(Ok(1)));
        assert_eq!(send_fut.as_mut().poll(&mut cx), Poll::Ready(()));
        assert_eq!(receiver.try_receive(), Some(Ok(2)));
    }

    #[test]
    fn test_receive_future_reregisters_after_spurious_wake() {
        use core::pin::pin;
        use core::task::Poll;
        static BROADCAST: Broadcast<u8, 1, M> = Broadcast::new();

        let sender = BROADCAST.sender();
        let mut receiver = BROADCAST.receiver();

        let recv_fut = receiver.receive();
        let mut recv_fut = pin!(recv_fut);

        let mut cx = noop_context();

        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Pending);
        BROADCAST.recv_queue.wake_all();
        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(sender.try_send(9), Ok(()));
        assert_eq!(recv_fut.as_mut().poll(&mut cx), Poll::Ready(Ok(9)));
    }
}
