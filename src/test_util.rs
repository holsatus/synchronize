use core::{
    pin::Pin,
    task::{Context, Poll},
};

use futures::task::noop_waker_ref;
use futures_executor::LocalPool;

pub(crate) fn local_pool() -> LocalPool {
    LocalPool::new()
}

pub(crate) fn noop_context() -> Context<'static> {
    Context::from_waker(noop_waker_ref())
}

pub(crate) fn yield_now(count: usize) -> impl Future<Output = ()> {
    YieldNowFuture { count }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct YieldNowFuture {
    count: usize,
}

impl Future for YieldNowFuture {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.count == 0 {
            Poll::Ready(())
        } else {
            self.count -= 1;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}
