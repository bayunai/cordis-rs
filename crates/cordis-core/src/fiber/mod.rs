//! 插件 Fiber 公开类型与句柄。
//!
//! 公开 [`Fiber`]、[`FiberState`]、[`FiberStateChange`]；
//! 子模块：`state` 合法转换与通知，`lifecycle` 重启/替换/释放，`activate` 依赖就绪后 apply，
//! `coordinator` 持有可等待的生命周期协调器。

mod activate;
mod coordinator;
mod lifecycle;
mod ownership;
mod state;

pub(crate) use coordinator::{HandleHandoff, InitialMountWaitGuard, LifecycleOp};
pub(crate) use ownership::EffectOwnership;
pub(crate) use state::ActivateClaim;
pub use state::{FiberState, FiberStateChange};

use crate::{
    Context, CoreError, EffectContext, ServiceId, Services,
    effect::EffectScope,
    plugin::{Plugin, PluginDefinition},
};
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};

use coordinator::LifecycleCompletion;

/// 已挂载插件的可重启 / 可替换生命周期句柄。
pub struct Fiber {
    pub(crate) inner: Arc<FiberInner>,
}

type CallbackFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), CoreError>> + Send>>;
pub(crate) type InjectionCallback =
    Arc<dyn Fn(Services, EffectContext) -> CallbackFuture + Send + Sync>;

#[derive(Clone)]
pub(crate) enum InstanceBody {
    Plugin(Arc<dyn Plugin>),
    Callback(InjectionCallback),
}

/// 非拥有型实例控制句柄；克隆或丢弃不改变实例生命周期。
#[derive(Clone)]
pub struct FiberHandle {
    pub(crate) inner: Arc<FiberInner>,
}

impl FiberHandle {
    pub fn id(&self) -> u64 {
        self.inner.id
    }
    pub fn definition(&self) -> &PluginDefinition {
        &self.inner.definition
    }
    pub fn state(&self) -> FiberState {
        *self.inner.state.lock().expect("fiber state")
    }
    pub fn last_error(&self) -> Option<String> {
        self.inner.last_error.lock().expect("fiber error").clone()
    }
    pub fn is_disposed(&self) -> bool {
        self.inner.disposed.load(Ordering::Acquire)
    }
    pub fn missing_dependencies(&self) -> Vec<ServiceId> {
        self.inner.missing_dependencies()
    }
    pub fn snapshot(&self) -> crate::FiberSnapshot {
        self.inner.snapshot()
    }
    pub fn dispose(&self) {
        self.inner.dispose_now();
    }
    pub async fn dispose_wait(&self) -> Result<(), CoreError> {
        self.inner.check_lifecycle_wait()?;
        self.inner.dispose_wait_inner().await
    }
    pub async fn restart(&self) -> Result<(), CoreError> {
        self.inner.check_lifecycle_wait()?;
        self.inner
            .start_lifecycle(LifecycleOp::Restart)?
            .wait()
            .await
    }
}

pub(crate) struct FiberInner {
    pub(crate) id: u64,
    pub(crate) definition: PluginDefinition,
    pub(crate) parent_fiber_id: Option<u64>,
    pub(crate) context: Context,
    pub(crate) registry: Weak<crate::registry::Registry>,
    pub(crate) parent_scope: EffectScope,
    pub(crate) body: Mutex<InstanceBody>,
    pub(crate) dependencies: Mutex<Vec<ServiceId>>,
    pub(crate) ownership: Mutex<EffectOwnership>,
    /// 本轮 Fiber 释放的最终结果；供延迟 `dispose_wait` 读取同一错误。
    pub(crate) dispose_result: Mutex<Option<Result<(), crate::CoreError>>>,
    // 串行化状态写入和事件发送。发布诊断时必须先释放 state 锁，避免与 Registry 反序。
    pub(crate) transition: Mutex<()>,
    pub(crate) state: Mutex<FiberState>,
    pub(crate) last_error: Mutex<Option<String>>,
    pub(crate) resolved_providers: Mutex<Vec<crate::registry::provider::ProviderRevision>>,
    pub(crate) disposed: AtomicBool,
    pub(crate) busy: Mutex<bool>,
    pub(crate) lifecycle: Mutex<Option<Arc<LifecycleCompletion>>>,
    pub(crate) handoff: Mutex<HandleHandoff>,
}

impl Fiber {
    pub fn handle(&self) -> FiberHandle {
        FiberHandle {
            inner: self.inner.clone(),
        }
    }
    pub fn definition(&self) -> &PluginDefinition {
        &self.inner.definition
    }
    pub fn id(&self) -> u64 {
        self.inner.id
    }

    pub fn state(&self) -> FiberState {
        *self.inner.state.lock().expect("fiber state")
    }

    pub fn last_error(&self) -> Option<String> {
        self.inner.last_error.lock().expect("fiber error").clone()
    }

    pub fn is_disposed(&self) -> bool {
        self.inner.disposed.load(Ordering::Acquire) || matches!(self.state(), FiberState::Disposed)
    }

    pub fn missing_dependencies(&self) -> Vec<ServiceId> {
        self.inner.missing_dependencies()
    }

    pub fn snapshot(&self) -> crate::diagnostics::FiberSnapshot {
        self.inner.snapshot()
    }
}

impl FiberInner {
    pub(crate) fn missing_dependencies(&self) -> Vec<ServiceId> {
        let Some(registry) = self.registry.upgrade() else {
            return Vec::new();
        };
        let deps = self.dependencies.lock().expect("deps").clone();
        let Ok(state) = registry.state.lock() else {
            return Vec::new();
        };
        crate::registry::dependency_diagnostics(&state, &self.context, &deps).0
    }

    pub(crate) fn unavailable_dependencies(
        &self,
    ) -> Vec<crate::diagnostics::UnavailableDependencySnapshot> {
        let Some(registry) = self.registry.upgrade() else {
            return Vec::new();
        };
        let deps = self.dependencies.lock().expect("deps").clone();
        let Ok(state) = registry.state.lock() else {
            return Vec::new();
        };
        crate::registry::dependency_diagnostics(&state, &self.context, &deps).1
    }

    pub(crate) fn snapshot(&self) -> crate::diagnostics::FiberSnapshot {
        let state = *self.state.lock().expect("fiber state");
        let deps = self.dependencies.lock().expect("deps").clone();
        let missing = self.missing_dependencies();
        let unavailable = self.unavailable_dependencies();
        crate::diagnostics::FiberSnapshot {
            id: self.id,
            definition_id: self.definition.id(),
            parent_fiber_id: self.parent_fiber_id,
            name: self.definition.shared_name(),
            context_depth: self.context.context_depth(),
            state,
            dependencies: deps.iter().map(|d| d.as_str()).collect(),
            missing_dependencies: missing.iter().map(|d| d.as_str()).collect(),
            unavailable_dependencies: unavailable,
            last_error: self.last_error.lock().expect("fiber error").clone(),
            root_effect: self
                .ownership
                .lock()
                .expect("ownership")
                .live_scope()
                .map(|scope| scope.id()),
        }
    }

    pub(crate) fn needs_unmount_wait(&self) -> bool {
        self.ownership
            .lock()
            .map(|guard| guard.needs_unmount_wait())
            .unwrap_or(true)
            || !self.disposed.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod claim_tests {
    use super::*;
    use crate::CoreError;
    use async_trait::async_trait;
    use std::sync::Barrier;

    struct NoopPlugin;

    #[async_trait]
    impl Plugin for NoopPlugin {
        async fn apply(&self, _ctx: &Context) -> Result<(), CoreError> {
            Ok(())
        }
    }

    fn stub_fiber() -> Arc<FiberInner> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let handle = runtime.handle().clone();
        let core = {
            let _entered = runtime.enter();
            crate::Runtime::new().expect("core runtime")
        };
        let context = core.root();
        // Keep the runtime alive for the scope handle duration of this test.
        std::mem::forget(runtime);
        std::mem::forget(core);
        Arc::new(FiberInner {
            id: 1,
            definition: crate::PluginDefinition::named("test.noop"),
            parent_fiber_id: None,
            context,
            registry: Weak::new(),
            parent_scope: EffectScope::root(handle),
            body: Mutex::new(InstanceBody::Plugin(Arc::new(NoopPlugin))),
            dependencies: Mutex::new(Vec::new()),
            ownership: Mutex::new(EffectOwnership::Empty),
            dispose_result: Mutex::new(None),
            transition: Mutex::new(()),
            state: Mutex::new(FiberState::Pending),
            last_error: Mutex::new(None),
            resolved_providers: Mutex::new(Vec::new()),
            disposed: AtomicBool::new(false),
            busy: Mutex::new(false),
            lifecycle: Mutex::new(None),
            handoff: Mutex::new(HandleHandoff::Preparing),
        })
    }

    #[test]
    fn claim_activation_is_exclusive() {
        let fiber = stub_fiber();
        let barrier = Arc::new(Barrier::new(8));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let fiber = fiber.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                fiber.claim_activation()
            }));
        }
        let claimed = handles
            .into_iter()
            .map(|handle| handle.join().expect("join"))
            .filter(|claim| *claim == ActivateClaim::Claimed)
            .count();
        assert_eq!(claimed, 1);
        assert_eq!(*fiber.state.lock().expect("state"), FiberState::Loading);
    }
}
