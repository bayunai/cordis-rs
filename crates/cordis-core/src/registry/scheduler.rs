//! 后台重算调度。
//!
//! 在 Tokio Runtime 内驱动脏标记后的 inject / Fiber 重算；不拥有业务状态。

use crate::{
    CoreError, ServiceId,
    callback_context::in_user_lifecycle_callback,
    fiber::{FiberInner, FiberState},
    registry::Registry,
    service::resolver::resolve_provider_ids_into,
};
use std::sync::{Arc, atomic::Ordering};
use tokio::task::JoinHandle;

tokio::task_local! {
    /// 当前任务正处于锁外执行的 inject / Plugin::apply 用户 Future 中。
    static IN_RECOMPUTE_USER: ();
}

/// 生命周期变化必须覆盖同批的局部请求。空集合表示没有待处理的变化。
#[derive(Default)]
pub(super) struct Changes {
    all: bool,
    services: std::collections::HashSet<ServiceId>,
}

impl Changes {
    fn matches(&self, deps: &[ServiceId]) -> bool {
        self.all || deps.iter().any(|key| self.services.contains(key))
    }
}

struct RecomputeBatch {
    epoch: u64,
    unload: Vec<Arc<FiberInner>>,
    activate: Vec<Arc<FiberInner>>,
}

impl RecomputeBatch {
    fn is_empty(&self) -> bool {
        self.unload.is_empty() && self.activate.is_empty()
    }
}

impl Registry {
    /// 启动唯一的响应式重算调度器；必须在 Tokio Runtime 内调用一次。
    pub(crate) fn start_scheduler(self: &Arc<Self>) -> Result<(), CoreError> {
        let handle =
            tokio::runtime::Handle::try_current().map_err(|_| CoreError::SchedulerUnavailable)?;
        if self.scheduler_stopped.load(Ordering::Acquire) {
            return Err(CoreError::SchedulerUnavailable);
        }
        if self.scheduler_started.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let registry = Arc::clone(self);
        let cancel = self.scheduler_cancel.clone();
        let task = handle.spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = registry.wake.notified() => {
                        if cancel.is_cancelled() {
                            break;
                        }
                        registry.clone().recompute().await;
                    }
                }
            }
        });
        if let Ok(mut slot) = self.scheduler_task.lock() {
            *slot = Some(task);
        } else {
            task.abort();
            self.scheduler_started.store(false, Ordering::Release);
            return Err(CoreError::SchedulerUnavailable);
        }
        Ok(())
    }

    /// 同步发出停止信号并取出调度器 Handle（幂等）。
    fn request_stop_scheduler(&self) -> Option<JoinHandle<()>> {
        self.scheduler_stopped.store(true, Ordering::Release);
        self.scheduler_cancel.cancel();
        self.wake.notify_one();
        self.scheduler_task
            .lock()
            .ok()
            .and_then(|mut slot| slot.take())
    }

    /// 停止调度器并等待其退出（幂等）。
    pub(crate) async fn stop_scheduler(self: &Arc<Self>) {
        if let Some(task) = self.request_stop_scheduler() {
            let _ = task.await;
        }
    }

    /// 析构路径：发出停止信号并 abort 调度器任务以释放 Registry 强引用。
    pub(crate) fn abort_scheduler(&self) {
        if let Some(task) = self.request_stop_scheduler() {
            task.abort();
        }
    }

    pub(crate) fn scheduler_stopped(&self) -> bool {
        self.scheduler_stopped.load(Ordering::Acquire)
    }

    pub(crate) async fn settle(self: &Arc<Self>) {
        // 嵌套于本轮 recompute 的用户 Future：已在 flush 中，不可再等待 quiescent。
        if IN_RECOMPUTE_USER.try_with(|_| ()).is_ok() || in_user_lifecycle_callback() {
            return;
        }

        loop {
            // 先登记 waiter，再检查状态，避免丢失 notify_waiters。
            let notified = self.quiescent.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if !self.dirty.load(Ordering::Acquire)
                && !self.recomputing.load(Ordering::Acquire)
                && self.pending_jobs.load(Ordering::Acquire) == 0
            {
                let _guard = self.recompute_lock.lock().await;
                if !self.dirty.load(Ordering::Acquire)
                    && !self.recomputing.load(Ordering::Acquire)
                    && self.pending_jobs.load(Ordering::Acquire) == 0
                {
                    return;
                }
            }
            if self.scheduler_stopped.load(Ordering::Acquire) {
                let _guard = self.recompute_lock.lock().await;
                if !self.dirty.load(Ordering::Acquire)
                    && !self.recomputing.load(Ordering::Acquire)
                    && self.pending_jobs.load(Ordering::Acquire) == 0
                {
                    return;
                }
                drop(_guard);
                self.clone().recompute().await;
                continue;
            }
            // 等待者只唤醒已有工作，不能把局部变更扩大为全量重算。
            if self.dirty.load(Ordering::Acquire) {
                self.wake.notify_one();
            }
            notified.await;
        }
    }

    pub(crate) fn mark_dirty(self: &Arc<Self>) {
        self.request_recompute(None);
    }

    pub(super) fn mark_service_dirty(&self, key: ServiceId) {
        self.request_recompute(Some(key));
    }

    fn request_recompute(&self, service: Option<ServiceId>) {
        let mut changes = self.changes.lock().expect("scheduler changes");
        if let Some(key) = service {
            if !changes.all {
                changes.services.insert(key);
            }
        } else {
            changes.all = true;
        }
        self.dirty.store(true, Ordering::Release);
        self.recompute_epoch.fetch_add(1, Ordering::AcqRel);
        drop(changes);
        if self.scheduler_stopped.load(Ordering::Acquire) {
            return;
        }
        self.wake.notify_one();
    }

    /// 锁内取批 / 锁外执行用户 Future / 带 epoch 校验收尾。
    async fn recompute(self: Arc<Self>) {
        {
            let _guard = self.recompute_lock.lock().await;
            if self.recomputing.swap(true, Ordering::AcqRel) {
                // 已有会话在飞；本轮脏标记会由在飞会话收尾时看到。
                return;
            }
        }

        let mut batch_changes = Changes::default();
        loop {
            let batch = {
                let _guard = self.recompute_lock.lock().await;
                // 交换整批后立刻释放锁，分类期间的新请求进入下一批。
                batch_changes.services.clear();
                batch_changes.all = false;
                let epoch = {
                    let mut changes = self.changes.lock().expect("scheduler changes");
                    std::mem::swap(&mut *changes, &mut batch_changes);
                    self.dirty.store(false, Ordering::Release);
                    self.recompute_epoch.load(Ordering::Acquire)
                };
                let (unload, activate) = self.classify_fibers(&batch_changes);
                RecomputeBatch {
                    epoch,
                    unload,
                    activate,
                }
            };

            if batch.is_empty() {
                let _guard = self.recompute_lock.lock().await;
                let epoch_advanced = self.recompute_epoch.load(Ordering::Acquire) != batch.epoch;
                if self.dirty.load(Ordering::Acquire) || epoch_advanced {
                    continue;
                }
                self.recomputing.store(false, Ordering::Release);
                self.quiescent.notify_waiters();
                if self.dirty.load(Ordering::Acquire)
                    && !self.scheduler_stopped.load(Ordering::Acquire)
                {
                    self.wake.notify_one();
                }
                return;
            }

            // 锁外：用户 sync cleanup / unload wait / inject / Plugin::apply。
            let unloads = batch
                .unload
                .into_iter()
                .filter_map(|fiber| {
                    fiber
                        .start_lifecycle(crate::fiber::LifecycleOp::Unload)
                        .ok()
                })
                .collect::<Vec<_>>();
            for completion in unloads {
                self.spawn_recompute_job(async move {
                    let _ = completion.wait().await;
                });
            }
            for fiber in batch.activate {
                let registry = self.clone();
                self.spawn_recompute_job(async move {
                    IN_RECOMPUTE_USER
                        .scope((), registry.run_plugin_fiber(fiber))
                        .await;
                });
            }
            tokio::task::yield_now().await;
            // 生命周期完成和任务退出都会请求全量复核。
        }
    }

    fn spawn_recompute_job(
        self: &Arc<Self>,
        job: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        self.pending_jobs.fetch_add(1, Ordering::AcqRel);
        let registry = self.clone();
        tokio::spawn(async move {
            let _guard = RecomputeJobGuard(registry);
            job.await;
        });
    }

    /// 仅识别需 unload / 可 activate 的 Fiber；禁止在此 await。
    fn classify_fibers(&self, changes: &Changes) -> (Vec<Arc<FiberInner>>, Vec<Arc<FiberInner>>) {
        if !changes.all && changes.services.is_empty() {
            return (Vec::new(), Vec::new());
        }
        let fibers = {
            let Ok(state) = self.state.lock() else {
                return (Vec::new(), Vec::new());
            };
            state
                .fibers
                .values()
                .filter(|fiber| !fiber.disposed.load(Ordering::Acquire))
                .cloned()
                .collect::<Vec<_>>()
        };

        let mut unload = Vec::new();
        let mut activate = Vec::new();
        // 同一批次复用容量，快照仍在各自的锁内复制，解析时不持有 Fiber 锁。
        let mut deps = Vec::new();
        let mut resolved = Vec::new();
        let mut providers = Vec::new();
        for fiber in fibers {
            if fiber.disposed.load(Ordering::Acquire) {
                continue;
            }
            // 首次挂载专属 Context::plugin；Preparing 表示尚未交付，禁止 scheduler 抢占。
            if matches!(
                *fiber.handoff.lock().expect("handoff"),
                crate::fiber::HandleHandoff::Preparing
            ) {
                continue;
            }
            if fiber.busy.lock().map(|guard| *guard).unwrap_or(true) || fiber.lifecycle_in_flight()
            {
                continue;
            }
            // 只在可调度状态下解析依赖。释放状态锁后再进入 Registry，避免锁顺序反转。
            let state = *fiber.state.lock().expect("state");
            if !matches!(state, FiberState::Active | FiberState::Pending) {
                continue;
            }
            {
                let declared = fiber.dependencies.lock().expect("deps");
                if !changes.matches(&declared) {
                    continue;
                }
                deps.clone_from(&declared);
            }
            if state == FiberState::Active {
                resolved.clone_from(&fiber.resolved_providers.lock().expect("providers"));
            }
            {
                let Ok(state) = self.state.lock() else {
                    continue;
                };
                resolve_provider_ids_into(&state, &fiber.context, &deps, &mut providers);
            }
            let batch = match state {
                FiberState::Pending if providers.len() == deps.len() => &mut activate,
                FiberState::Active
                    if resolved != providers
                        || fiber
                            .ownership
                            .lock()
                            .expect("ownership")
                            .live_scope()
                            .is_some_and(|scope| scope.is_disposed()) =>
                {
                    &mut unload
                }
                _ => continue,
            };
            // 只对候选操作复核状态；并发重启或替换结束时会再次触发重算。
            if *fiber.state.lock().expect("state") == state {
                batch.push(fiber);
            }
        }
        (unload, activate)
    }

    async fn run_plugin_fiber(self: &Arc<Self>, fiber: Arc<FiberInner>) {
        // Failed is stored on the fiber; Pending Ok is intentional when deps race.
        let _ = fiber.try_activate().await;
    }
}

struct RecomputeJobGuard(Arc<Registry>);

impl Drop for RecomputeJobGuard {
    fn drop(&mut self) {
        self.0.mark_dirty();
        self.0.pending_jobs.fetch_sub(1, Ordering::AcqRel);
        self.0.quiescent.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ServiceKey;

    #[test]
    fn changes_merge_services_and_full_requests_dominate() {
        let registry = Registry::new();
        let a = ServiceKey::<usize>::new("a").id();
        let b = ServiceKey::<usize>::new("b").id();
        let c = ServiceKey::<usize>::new("c").id();
        registry.mark_service_dirty(a);
        registry.mark_service_dirty(b);
        registry.mark_service_dirty(a);
        {
            let batch = registry.changes.lock().unwrap();
            assert_eq!(batch.services.len(), 2);
            assert!(batch.matches(&[c, a]));
            assert!(batch.matches(&[b]));
            assert!(!batch.matches(&[c]));
            assert!(!batch.matches(&[]));
        }
        registry.mark_dirty();
        registry.mark_service_dirty(c);
        assert!(registry.changes.lock().unwrap().matches(&[]));
    }
}
