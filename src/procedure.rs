use core::{sync::atomic::Ordering, task::Poll};
use maitake_sync::wait_map::{Wait, WaitMap};
use mutex::{ConstInit, ScopedRawMutex};
use portable_atomic::AtomicUsize;

use pin_project::pin_project;

use crate::signal::Signal;

use super::signal::{SignalReceive, SignalSend};

/// A request-response channel pairing a single-element sender with a response map.
///
/// One task sends requests via [`Procedure::request`] and awaits a typed response;
/// another task receives requests via [`Procedure::receive_request`] and responds
/// using the returned [`Handle`].
pub struct Procedure<Req, Res, M: ScopedRawMutex> {
    index: AtomicUsize,
    signal: Signal<(Req, usize), M>,
    map: WaitMap<usize, Option<Res>, M>,
}

/// Future that resolves with the next pending request and its associated [`Handle`].
///
/// Obtained by calling [`Procedure::receive_request`].
#[pin_project::pin_project]
#[must_use = "futures do nothing unless `.await`ed or `poll`ed"]
pub struct ProcedureReceive<'a, Req, Res, M: ScopedRawMutex> {
    map: &'a WaitMap<usize, Option<Res>, M>,
    #[pin]
    recv: SignalReceive<'a, (Req, usize), M>,
}

impl<'a, Req, Res, M: ScopedRawMutex> ProcedureReceive<'a, Req, Res, M> {
    pub(crate) fn new(procedure: &'a Procedure<Req, Res, M>) -> Self {
        ProcedureReceive {
            map: &procedure.map,
            recv: procedure.signal.receive(),
        }
    }
}

impl<'a, Req, Res, M: ScopedRawMutex> Future for ProcedureReceive<'a, Req, Res, M> {
    type Output = (Req, Handle<'a, Res, M>);

    fn poll(
        mut self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> Poll<Self::Output> {
        let mut this = self.as_mut().project();

        match this.recv.as_mut().poll(cx) {
            Poll::Ready((request, index)) => Poll::Ready((
                request,
                Handle {
                    map: *this.map,
                    index,
                },
            )),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Future that sends a request and resolves with the server's response.
///
/// Obtained by calling [`Procedure::request`]. Resolves to `None` if the [`Handle`]
/// was dropped without a response being sent.
#[pin_project]
#[must_use = "futures do nothing unless `.await`ed or `poll`ed"]
pub struct ProcedureRequest<'a, Req, Res, M: ScopedRawMutex> {
    #[pin]
    send: SignalSend<'a, (Req, usize), M>,
    #[pin]
    wait: Wait<'a, usize, Option<Res>, M>,
}

impl<'a, Req, Res, M: ScopedRawMutex> ProcedureRequest<'a, Req, Res, M> {
    pub(crate) fn new(procedure: &'a Procedure<Req, Res, M>, req: Req) -> Self {
        // Assume that if the usize wraps around, the indices may be reused
        let index = procedure.index.fetch_add(1, Ordering::Relaxed);
        ProcedureRequest {
            send: procedure.signal.send((req, index)),
            wait: procedure.map.wait(index),
        }
    }
}

impl<'a, Req, Res, M: ScopedRawMutex> Future for ProcedureRequest<'a, Req, Res, M> {
    type Output = Option<Res>;

    fn poll(
        mut self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> Poll<Self::Output> {
        let mut this = self.as_mut().project();

        // Register or poll our waker in the WaitMap
        if let Poll::Ready(response) = this.wait.as_mut().poll(cx) {
            return Poll::Ready(response.ok().flatten());
        }

        // Ensure the message is sent,
        _ = this.send.as_mut().poll(cx);

        Poll::Pending
    }
}

impl<M: ScopedRawMutex + ConstInit, Req, Res> Default for Procedure<Req, Res, M> {
    fn default() -> Self {
        Procedure::new()
    }
}

impl<M: ScopedRawMutex, Req, Res> Procedure<Req, Res, M> {
    /// Creates a new, empty `Procedure`.
    pub const fn new() -> Self
    where
        M: ConstInit,
    {
        Self {
            signal: Signal::new(),
            index: AtomicUsize::new(0),
            map: WaitMap::new_with_raw_mutex(M::INIT),
        }
    }

    /// Returns a future that receives the next pending request and its associated [`Handle`].
    pub fn receive(&self) -> ProcedureReceive<'_, Req, Res, M> {
        ProcedureReceive::new(self)
    }

    /// Returns a future that sends `req` and resolves with the server's response.
    ///
    /// Returns `None` if the responder dropped the [`Handle`] without responding.
    pub fn request(&self, req: Req) -> ProcedureRequest<'_, Req, Res, M> {
        ProcedureRequest::new(self, req)
    }
}

/// A handle used by the server to respond to a specific request.
///
/// Obtained from [`Procedure::receive_request`]. If this handle is dropped without
/// calling [`Handle::respond`], the requester receives `None`.
pub struct Handle<'a, Res, M: ScopedRawMutex> {
    map: &'a WaitMap<usize, Option<Res>, M>,
    index: usize,
}

impl<'a, Res, M: ScopedRawMutex> Handle<'a, Res, M> {
    /// Responds to the request, consuming the handle and waking the requester.
    pub fn respond(self, res: Res) {
        self.map.wake(&self.index, Some(res));
        core::mem::forget(self);
    }

    // Notifies the requester that the request was closed without a response.
    fn close(&self) {
        self.map.wake(&self.index, None);
    }
}

impl<'a, Res, M: ScopedRawMutex> Drop for Handle<'_, Res, M> {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use crate::test_util::{local_pool, noop_context};
    use futures::task::SpawnExt;

    use maitake_sync::blocking::DefaultMutex as M;

    use super::*;

    #[derive(Debug)]
    enum Command {
        Task(bool),
        Exit,
    }

    #[derive(Debug, PartialEq)]
    enum Response {
        Accepted,
        Rejected,
    }

    #[test]
    fn test_async_request_response_loop() {
        static PROCEDURE: Procedure<Command, Response, M> = Procedure::new();
        let mut spawner = local_pool();

        spawner
            .spawner()
            .spawn(async {
                loop {
                    let (req, handle) = PROCEDURE.receive().await;

                    match req {
                        Command::Task(foo) => {
                            handle.respond(match foo {
                                true => Response::Accepted,
                                false => Response::Rejected,
                            });
                        }
                        Command::Exit => {
                            handle.respond(Response::Accepted);
                            break;
                        }
                    }
                }
            })
            .unwrap();

        spawner
            .spawner()
            .spawn(async {
                let response = PROCEDURE.request(Command::Task(true)).await;
                assert_eq!(response, Some(Response::Accepted));

                let response = PROCEDURE.request(Command::Task(false)).await;
                assert_eq!(response, Some(Response::Rejected));

                let response = PROCEDURE.request(Command::Exit).await;
                assert_eq!(response, Some(Response::Accepted));
            })
            .unwrap();

        spawner.run();
    }

    #[test]
    fn test_dropped_handle_returns_none() {
        static PROCEDURE: Procedure<Command, Response, M> = Procedure::new();
        let mut spawner = local_pool();

        spawner
            .spawner()
            .spawn(async {
                let (_req, handle) = PROCEDURE.receive().await;
                drop(handle);
            })
            .unwrap();

        spawner
            .spawner()
            .spawn(async {
                let response = PROCEDURE.request(Command::Task(true)).await;
                assert_eq!(response, None);
            })
            .unwrap();

        spawner.run();
    }

    #[test]
    fn test_request_future_state_machine_handles_spurious_polls() {
        use core::pin::pin;
        use core::task::Poll;

        static PROCEDURE: Procedure<Command, Response, M> = Procedure::new();

        let req_future = PROCEDURE.request(Command::Task(true));
        let mut req_future = pin!(req_future);

        let mut cx = noop_context();

        assert_eq!(req_future.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(req_future.as_mut().poll(&mut cx), Poll::Pending);
        let (_req, handle) = futures_executor::block_on(PROCEDURE.receive());
        assert_eq!(req_future.as_mut().poll(&mut cx), Poll::Pending);
        handle.respond(Response::Accepted);
        assert_eq!(
            req_future.as_mut().poll(&mut cx),
            Poll::Ready(Some(Response::Accepted))
        );
    }

    #[test]
    fn test_multiple_sequential_requests_roundtrip() {
        static PROCEDURE: Procedure<u8, u8, M> = Procedure::new();
        let mut spawner = local_pool();

        spawner
            .spawner()
            .spawn(async {
                for _ in 0..4 {
                    let (req, handle) = PROCEDURE.receive().await;
                    handle.respond(req.wrapping_add(1));
                }
            })
            .unwrap();

        spawner
            .spawner()
            .spawn(async {
                assert_eq!(PROCEDURE.request(10).await, Some(11));
                assert_eq!(PROCEDURE.request(20).await, Some(21));
                assert_eq!(PROCEDURE.request(250).await, Some(251));
                assert_eq!(PROCEDURE.request(0).await, Some(1));
            })
            .unwrap();

        spawner.run();
    }

    #[test]
    fn test_receive_request_is_pending_when_empty() {
        use core::pin::pin;

        static PROCEDURE: Procedure<u8, u8, M> = Procedure::new();

        let mut cx = noop_context();

        let recv_fut = PROCEDURE.receive();
        let mut recv_fut = pin!(recv_fut);

        assert_eq!(recv_fut.as_mut().poll(&mut cx).is_pending(), true);
    }

    #[test]
    fn test_default_constructor() {
        let procedure: Procedure<u8, u8, M> = Procedure::default();
        futures_executor::block_on(async {
            let responder = async {
                let (req, handle) = procedure.receive().await;
                handle.respond(req + 1);
            };

            let requester = async {
                assert_eq!(procedure.request(10).await, Some(11));
            };

            futures::join!(responder, requester);
        });
    }
}
