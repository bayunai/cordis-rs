//! Provider “已注册但未就绪”合同：严格解析、结构化诊断与可用性重算。

#[path = "common/helpers.rs"]
mod common;
use common::*;
use cordis_core::{ProviderAvailability, ProviderSnapshot};

fn availability(ready: &AtomicBool) -> ProviderAvailability {
    if ready.load(Ordering::SeqCst) {
        ProviderAvailability::Ready
    } else {
        ProviderAvailability::Unavailable {
            reason: Arc::from("connector is not ready"),
        }
    }
}

#[tokio::test]
async fn checked_provider_is_registered_but_strictly_unavailable_until_refreshed() {
    let runtime = runtime();
    let root = runtime.root();
    let ready = Arc::new(AtomicBool::new(false));
    let check_ready = ready.clone();
    let handle = root
        .provide_checked(NUMBER, Number(7), move || availability(&check_ready))
        .unwrap();

    assert!(matches!(
        root.get(NUMBER),
        Err(CoreError::ServiceUnavailable { .. })
    ));

    let snapshot = runtime.diagnostics();
    let provider = snapshot
        .providers
        .iter()
        .find(|provider: &&ProviderSnapshot| provider.service == NUMBER.id().as_str())
        .unwrap();
    assert!(matches!(
        &provider.availability,
        ProviderAvailability::Unavailable { reason } if reason.as_ref() == "connector is not ready"
    ));

    ready.store(true, Ordering::SeqCst);
    handle.refresh().unwrap();
    assert_eq!(root.get(NUMBER).unwrap().0, 7);
    runtime.shutdown().await.unwrap();
}

#[tokio::test]
async fn checked_provider_rebuilds_injection_across_unavailable_ready_flip() {
    let runtime = runtime();
    let root = runtime.root();
    let ready = Arc::new(AtomicBool::new(false));
    let check_ready = ready.clone();
    let provider = root
        .provide_checked(NUMBER, Number(7), move || availability(&check_ready))
        .unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let observed = runs.clone();
    let injection = root
        .inject([NUMBER.id()], move |services, _effect| {
            let observed = observed.clone();
            async move {
                assert_eq!(services.get(NUMBER)?.0, 7);
                observed.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .unwrap();

    wait_injection(&injection, FiberState::Pending).await;
    ready.store(true, Ordering::SeqCst);
    provider.refresh().unwrap();
    wait_injection(&injection, FiberState::Active).await;
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    ready.store(false, Ordering::SeqCst);
    provider.refresh().unwrap();
    wait_injection(&injection, FiberState::Pending).await;

    // 不等待中间调度：revision 必须使 Ready→Unavailable→Ready 仍触发重建。
    ready.store(true, Ordering::SeqCst);
    provider.refresh().unwrap();
    wait_until(|| runs.load(Ordering::SeqCst) == 2).await;
    assert_eq!(injection.state(), FiberState::Active);
    runtime.shutdown().await.unwrap();
}

#[tokio::test]
async fn unavailable_local_provider_shadows_ready_parent_without_fallback() {
    let runtime = runtime();
    let root = runtime.root();
    root.provide(NUMBER, Number(1)).unwrap();
    let child = root.extend().unwrap();
    let ready = Arc::new(AtomicBool::new(false));
    let check_ready = ready.clone();
    let _provider = child
        .provide_checked(NUMBER, Number(2), move || availability(&check_ready))
        .unwrap();

    assert!(matches!(
        child.get(NUMBER),
        Err(CoreError::ServiceUnavailable { .. })
    ));
    assert_eq!(root.get(NUMBER).unwrap().0, 1);
    runtime.shutdown().await.unwrap();
}

#[tokio::test]
async fn checked_provider_handle_fails_after_owner_scope_is_disposed() {
    let runtime = runtime();
    let root = runtime.root();
    let effect = root.effect().unwrap();
    let ready = Arc::new(AtomicBool::new(true));
    let check_ready = ready.clone();
    let provider = effect
        .provide_checked(NUMBER, Number(7), move || availability(&check_ready))
        .unwrap();
    effect.dispose();
    assert!(matches!(
        provider.refresh(),
        Err(CoreError::ProviderDisposed { .. })
    ));
    runtime.shutdown().await.unwrap();
}

#[tokio::test]
async fn provider_from_loading_plugin_is_only_available_after_plugin_becomes_active() {
    struct SelfProviding;

    cordis_core::plugin_definition!(static SELFPROVIDING_DEFINITION = "test.self-providing@1";);

    #[async_trait]
    impl Plugin for SelfProviding {
        async fn apply(&self, ctx: &Context) -> Result<(), CoreError> {
            ctx.provide(NUMBER, Number(7))?;
            assert!(matches!(
                ctx.get(NUMBER),
                Err(CoreError::ServiceUnavailable { .. })
            ));
            Ok(())
        }
    }

    let runtime = runtime();
    let root = runtime.root();
    let _fiber = root
        .plugin(&SELFPROVIDING_DEFINITION, Arc::new(SelfProviding))
        .await
        .unwrap();
    assert_eq!(root.get(NUMBER).unwrap().0, 7);
    runtime.shutdown().await.unwrap();
}

#[tokio::test]
async fn refresh_check_panic_marks_provider_unavailable_without_stopping_runtime() {
    let runtime = runtime();
    let root = runtime.root();
    let should_panic = Arc::new(AtomicBool::new(false));
    let check_panic = should_panic.clone();
    let provider = root
        .provide_checked(NUMBER, Number(7), move || {
            if check_panic.load(Ordering::SeqCst) {
                panic!("health state corrupted");
            }
            ProviderAvailability::Ready
        })
        .unwrap();
    assert_eq!(root.get(NUMBER).unwrap().0, 7);

    should_panic.store(true, Ordering::SeqCst);
    assert!(matches!(
        provider.refresh(),
        Err(CoreError::ProviderCheck(_))
    ));
    assert!(matches!(
        root.get(NUMBER),
        Err(CoreError::ServiceUnavailable { .. })
    ));
    assert!(matches!(
        runtime.diagnostics().providers[0].availability,
        ProviderAvailability::Unavailable { .. }
    ));
    runtime.settle().await;
    runtime.shutdown().await.unwrap();
}

#[tokio::test]
async fn checked_provider_drives_plugin_pending_unload_and_reactivation() {
    struct Consumer {
        runs: Arc<AtomicUsize>,
    }

    cordis_core::plugin_definition!(static CONSUMER_DEFINITION = "test.checked-provider-consumer@1";);

    #[async_trait]
    impl Plugin for Consumer {
        fn inject(&self) -> Vec<cordis_core::ServiceId> {
            vec![NUMBER.id()]
        }

        async fn apply(&self, ctx: &Context) -> Result<(), CoreError> {
            assert_eq!(ctx.get(NUMBER)?.0, 7);
            self.runs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    let runtime = runtime();
    let root = runtime.root();
    let mut state_events = runtime.subscribe_fiber_states();
    let ready = Arc::new(AtomicBool::new(false));
    let check_ready = ready.clone();
    let provider = root
        .provide_checked(NUMBER, Number(7), move || availability(&check_ready))
        .unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let fiber = root
        .plugin(
            &CONSUMER_DEFINITION,
            Arc::new(Consumer { runs: runs.clone() }),
        )
        .await
        .unwrap();
    assert_eq!(fiber.state(), FiberState::Pending);
    assert_eq!(fiber.snapshot().unavailable_dependencies.len(), 1);
    let pending_event = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            let event = state_events.recv().await.unwrap();
            if event.fiber_id == fiber.id() && event.current == FiberState::Pending {
                break event;
            }
        }
    })
    .await
    .expect("pending state event");
    assert_eq!(pending_event.unavailable_dependencies.len(), 1);

    ready.store(true, Ordering::SeqCst);
    provider.refresh().unwrap();
    wait_until(|| fiber.state() == FiberState::Active).await;
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    ready.store(false, Ordering::SeqCst);
    provider.refresh().unwrap();
    wait_until(|| fiber.state() == FiberState::Pending).await;
    assert_eq!(fiber.snapshot().unavailable_dependencies.len(), 1);
    runtime.shutdown().await.unwrap();
}

#[tokio::test]
async fn coalesced_changes_rebuild_only_affected_consumers_and_preserve_isolation() {
    let runtime = runtime();
    let root = runtime.root();
    let a = ServiceKey::<usize>::new("batch.a");
    let b = ServiceKey::<usize>::new("batch.b");
    let (isolated, _) = root.isolate(a).unwrap();
    isolated.provide(a, 3).unwrap();
    let ready = Arc::new(AtomicBool::new(true));
    let flag = ready.clone();
    let first = root
        .provide_checked(a, 1, move || availability(&flag))
        .unwrap();
    let flag = ready.clone();
    let second = root
        .provide_checked(b, 2, move || availability(&flag))
        .unwrap();
    let runs = Arc::new([const { AtomicUsize::new(0) }; 4]);
    for (i, (ctx, deps)) in [
        (&root, vec![a.id()]),
        (&root, vec![b.id()]),
        (&root, vec![b.id(), a.id()]),
        (&isolated, vec![a.id()]),
    ]
    .into_iter()
    .enumerate()
    {
        let calls = runs.clone();
        ctx.inject(deps, move |_, _| {
            calls[i].fetch_add(1, Ordering::SeqCst);
            async { Ok(()) }
        })
        .unwrap();
    }
    runtime.settle().await;
    // 当前线程不让出执行权，同批多次刷新必须保留两个服务的 revision。
    for up in [false, true] {
        ready.store(up, Ordering::SeqCst);
        first.refresh().unwrap();
        second.refresh().unwrap();
    }
    runtime.settle().await;
    assert_eq!(
        runs.each_ref().map(|n| n.load(Ordering::SeqCst)),
        [2, 2, 2, 1]
    );
    runtime.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_registration_and_settle_do_not_lose_service_changes() {
    let runtime = runtime();
    let root = runtime.root();
    let keys = ["batch.1", "batch.2", "batch.3", "batch.4"].map(ServiceKey::<usize>::new);
    let mut consumers = Vec::new();
    for key in keys {
        consumers.push(root.inject([key.id()], |_, _| async { Ok(()) }).unwrap());
    }
    runtime.settle().await;
    let barrier = Arc::new(tokio::sync::Barrier::new(keys.len() + 1));
    let mut workers = Vec::new();
    for key in keys {
        let root = root.clone();
        let gate = barrier.clone();
        workers.push(tokio::spawn(async move {
            gate.wait().await;
            root.provide(key, 1).unwrap();
        }));
    }
    barrier.wait().await;
    for worker in workers {
        worker.await.unwrap();
    }
    tokio::join!(runtime.settle(), runtime.settle());
    assert!(consumers.iter().all(|f| f.state() == FiberState::Active));
    runtime.shutdown().await.unwrap();
}
