//! [`EffectContext`]：可处置资源的注册入口。
//!
//! 在 `inject` / `effect` 回调中提供 provide、事件监听与受控任务等 API；
//! 资源所有权归 `effect` 模块的 EffectScope，本文件只暴露 Context 侧门面。

use super::Context;
use crate::FiberHandle;
use crate::{
    ConfigKey, CoreError, ProviderAvailability, ProviderHandle, ServiceId, ServiceKey, Services,
    callback_context::{LifecycleFrame, USER_LIFECYCLE_CALLBACK},
    effect::EffectHandle,
    event::{EventKey, ListenOptions, Next, ParallelKey, SerialKey, Unsubscribe, WaterfallKey},
    logger::{LogExporter, Logger},
};
use std::{future::Future, sync::Arc};
use tokio_util::sync::CancellationToken;

/// `inject()` 或 `effect()` 回调中拥有资源的 Context。
#[derive(Clone)]
pub struct EffectContext {
    pub(crate) context: Context,
}

impl EffectContext {
    pub fn provide<T: Send + Sync + 'static>(
        &self,
        key: ServiceKey<T>,
        service: T,
    ) -> Result<(), CoreError> {
        self.context.provide(key, service)
    }

    pub fn provide_checked<T, F>(
        &self,
        key: ServiceKey<T>,
        service: T,
        check: F,
    ) -> Result<ProviderHandle, CoreError>
    where
        T: Send + Sync + 'static,
        F: Fn() -> ProviderAvailability + Send + Sync + 'static,
    {
        self.context.provide_checked(key, service, check)
    }

    pub fn get<T: Send + Sync + 'static>(&self, key: ServiceKey<T>) -> Result<Arc<T>, CoreError> {
        self.context.get(key)
    }

    pub fn extend(&self) -> Result<Context, CoreError> {
        self.context.extend()
    }

    pub fn intercept<T: Send + Sync + 'static>(
        &self,
        key: ConfigKey<T>,
        value: T,
    ) -> Result<Context, CoreError> {
        self.context.intercept(key, value)
    }

    pub fn config<T: Send + Sync + 'static>(&self, key: ConfigKey<T>) -> Result<Arc<T>, CoreError> {
        self.context.config(key)
    }

    pub fn inject<I, F, Fut>(&self, dependencies: I, callback: F) -> Result<FiberHandle, CoreError>
    where
        I: IntoIterator<Item = ServiceId>,
        F: Fn(Services, EffectContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), CoreError>> + Send + 'static,
    {
        self.context.inject(dependencies, callback)
    }

    pub fn on<T, F>(&self, key: EventKey<T>, handler: F) -> Result<Unsubscribe, CoreError>
    where
        T: Send + Sync + 'static,
        F: Fn(&T) -> Result<(), CoreError> + Send + Sync + 'static,
    {
        self.context.on(key, handler)
    }

    pub fn on_with_options<T, F>(
        &self,
        key: EventKey<T>,
        options: ListenOptions<T>,
        handler: F,
    ) -> Result<Unsubscribe, CoreError>
    where
        T: Send + Sync + 'static,
        F: Fn(&T) -> Result<(), CoreError> + Send + Sync + 'static,
    {
        self.context.on_with_options(key, options, handler)
    }

    pub fn emit<T: Send + Sync + 'static>(
        &self,
        key: EventKey<T>,
        payload: &T,
    ) -> Result<(), CoreError> {
        self.context.emit(key, payload)
    }

    pub fn on_waterfall<T, F, Fut>(
        &self,
        key: WaterfallKey<T>,
        handler: F,
    ) -> Result<Unsubscribe, CoreError>
    where
        T: Send + Sync + 'static,
        F: Fn(T, Next<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T, CoreError>> + Send + 'static,
    {
        self.context.on_waterfall(key, handler)
    }

    pub fn on_waterfall_with_options<T, F, Fut>(
        &self,
        key: WaterfallKey<T>,
        options: ListenOptions<T>,
        handler: F,
    ) -> Result<Unsubscribe, CoreError>
    where
        T: Send + Sync + 'static,
        F: Fn(T, Next<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T, CoreError>> + Send + 'static,
    {
        self.context
            .on_waterfall_with_options(key, options, handler)
    }

    pub async fn waterfall<T: Send + Sync + 'static>(
        &self,
        key: WaterfallKey<T>,
        value: T,
    ) -> Result<T, CoreError> {
        self.context.waterfall(key, value).await
    }

    pub fn on_serial<T, R, F, Fut>(
        &self,
        key: SerialKey<T, R>,
        handler: F,
    ) -> Result<Unsubscribe, CoreError>
    where
        T: Send + Sync + 'static,
        R: Send + Sync + 'static,
        F: Fn(&T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<R>, CoreError>> + Send + 'static,
    {
        self.context.on_serial(key, handler)
    }

    pub fn on_serial_with_options<T, R, F, Fut>(
        &self,
        key: SerialKey<T, R>,
        options: ListenOptions<T>,
        handler: F,
    ) -> Result<Unsubscribe, CoreError>
    where
        T: Send + Sync + 'static,
        R: Send + Sync + 'static,
        F: Fn(&T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<R>, CoreError>> + Send + 'static,
    {
        self.context.on_serial_with_options(key, options, handler)
    }

    pub async fn serial<T: Send + Sync + 'static, R: Send + Sync + 'static>(
        &self,
        key: SerialKey<T, R>,
        payload: &T,
    ) -> Result<Option<R>, CoreError> {
        self.context.serial(key, payload).await
    }

    pub fn on_parallel<T, F, Fut>(
        &self,
        key: ParallelKey<T>,
        handler: F,
    ) -> Result<Unsubscribe, CoreError>
    where
        T: Send + Sync + 'static,
        F: Fn(&T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), CoreError>> + Send + 'static,
    {
        self.context.on_parallel(key, handler)
    }

    pub fn on_parallel_with_options<T, F, Fut>(
        &self,
        key: ParallelKey<T>,
        options: ListenOptions<T>,
        handler: F,
    ) -> Result<Unsubscribe, CoreError>
    where
        T: Send + Sync + 'static,
        F: Fn(&T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), CoreError>> + Send + 'static,
    {
        self.context.on_parallel_with_options(key, options, handler)
    }

    pub async fn parallel<T: Send + Sync + 'static>(
        &self,
        key: ParallelKey<T>,
        payload: &T,
    ) -> Result<(), CoreError> {
        self.context.parallel(key, payload).await
    }

    /// 注册同步清理；实际执行在消费者排空后，不保证在 `dispose()` 返回前发生。
    pub fn on_dispose(&self, callback: impl FnOnce() + Send + 'static) {
        self.context.inner.scope.on_dispose(callback);
    }

    /// 注册仅在 Scope 首次释放时执行一次的异步收尾；不接收取消令牌。
    pub fn on_dispose_async<F, Fut>(&self, disposer: F) -> Result<(), CoreError>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), CoreError>> + Send + 'static,
    {
        self.context.inner.scope.on_dispose_async(disposer)
    }

    /// 本 Scope 的独立令牌；受控释放在消费者排空后才发出取消信号。
    pub fn cancellation_token(&self) -> CancellationToken {
        self.context.inner.scope.cancellation()
    }

    /// 请求释放当前 Effect 树，立即拒绝新工作；消费者排空后才取消任务，等待任务退出后再执行清理。
    /// 此调用不等待；清理错误上收至父 Scope，之后可用 `dispose_wait` 加入同一轮结果。
    pub fn dispose(&self) {
        self.context.inner.scope.dispose();
    }

    /// 请求释放并等待消费者、回调、受控任务和清理完整结束（无超时）。
    /// 取消等待不取消内部协调器；反向等待当前生命周期回调时报 `LifecycleReentrant`。
    pub async fn dispose_wait(&self) -> Result<(), CoreError> {
        self.context.inner.scope.dispose_wait().await
    }

    /// 受控释放会等待任务退出后再执行同一 Scope 的清理回调。
    /// 任务应响应取消令牌，避免等待这些清理回调发出退出信号。
    /// 返回值可通过句柄等待，丢弃句柄不会取消任务。业务错误属于返回值。
    /// Scope 发出取消信号后任务仍能正常返回，panic 同时报告给句柄和释放协调器。
    pub fn spawn<F, Fut>(&self, task: F) -> Result<crate::TaskHandle<Fut::Output>, CoreError>
    where
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
    {
        if self.context.is_disposed() {
            return Err(CoreError::ContextDisposed);
        }
        let cancellation = self.cancellation_token();
        let future = task(cancellation);
        self.context
            .inner
            .scope
            .spawn_task(USER_LIFECYCLE_CALLBACK.scope(
                LifecycleFrame {
                    scope: self.context.inner.scope.clone(),
                },
                future,
            ))
    }

    pub fn logger(&self) -> Result<Logger, CoreError> {
        self.context.logger()
    }

    pub fn logger_named(&self, name: impl Into<String>) -> Result<Logger, CoreError> {
        self.context.logger_named(name)
    }

    pub fn register_log_exporter(&self, exporter: Arc<dyn LogExporter>) -> Result<(), CoreError> {
        self.context.register_log_exporter(exporter)
    }

    pub fn as_context(&self) -> &Context {
        &self.context
    }

    /// 当前 Effect 的具名诊断句柄。
    pub fn handle(&self) -> EffectHandle {
        EffectHandle::from_scope(self.context.inner.scope.clone())
    }

    /// 当前 EffectScope 下仍登记的直接子 Scope 数量（诊断/测试用）。
    pub fn child_scope_count(&self) -> usize {
        self.context.inner.scope.child_scope_count()
    }
}
