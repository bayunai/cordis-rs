//! Scope 保留 Tokio 的 JoinHandle，调用者只拥有单次结果接收端。
use futures_util::FutureExt;
use std::{
    future::Future,
    panic::{AssertUnwindSafe, resume_unwind},
    pin::Pin,
    task::{Context, Poll},
};
use tokio::sync::oneshot;

/// 受控任务未能交付结果。业务错误由任务的返回类型表达。
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TaskError {
    #[error("受控任务发生 panic")]
    Panicked,
    #[error("受控任务在返回结果前被中止")]
    Cancelled,
}

/// 一次性任务结果。丢弃句柄只放弃结果，Scope 仍会等待任务退出。
/// 需要处理业务错误时请保留并等待句柄。
#[derive(Debug)]
pub struct TaskHandle<T>(oneshot::Receiver<Result<T, TaskError>>);

impl<T> Future for TaskHandle<T> {
    type Output = Result<T, TaskError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map(|result| match result {
            Ok(output) => output,
            Err(_) => Err(TaskError::Cancelled),
        })
    }
}

impl<T: Send + 'static> TaskHandle<T> {
    pub(super) fn wrap(
        future: impl Future<Output = T> + Send + 'static,
    ) -> (Self, impl Future<Output = ()> + Send) {
        let (tx, rx) = oneshot::channel();
        (Self(rx), async move {
            match AssertUnwindSafe(future).catch_unwind().await {
                Ok(value) => {
                    drop(tx.send(Ok(value)));
                }
                Err(payload) => {
                    drop(tx.send(Err(TaskError::Panicked)));
                    // 将同一次 panic 交回 Tokio，维持 Scope 释放时的错误聚合。
                    resume_unwind(payload);
                }
            }
        })
    }
}
