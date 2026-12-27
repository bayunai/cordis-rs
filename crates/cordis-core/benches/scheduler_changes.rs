//! cargo bench -p cordis-core --bench scheduler_changes
//! 单线程测量两次 refresh + settle 的中位数，建图和断言均在计时外。
use cordis_core::{FiberState, ProviderAvailability, Runtime, ServiceKey};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    },
    time::Instant,
};
const CHANGED: ServiceKey<usize> = ServiceKey::new("changed");
const STABLE: ServiceKey<usize> = ServiceKey::new("stable");
const MISSING: ServiceKey<usize> = ServiceKey::new("missing");

#[tokio::main(flavor = "current_thread")]
async fn main() {
    for (count, affected, name) in [
        (128, 0, "unrelated"),
        (128, 1, "sparse"),
        (128, 128, "dense"),
        (1024, 0, "unrelated"),
        (1024, 1, "sparse"),
        (1024, 1, "pending"),
        (1024, 1, "wide"),
    ] {
        let runtime = Runtime::new().unwrap();
        let root = runtime.root();
        root.provide(STABLE, 1).unwrap();
        let extra = ["two", "three", "four"].map(|id| {
            let key = ServiceKey::<usize>::new(id);
            root.provide(key, 1).unwrap();
            key.id()
        });
        let ready = Arc::new(AtomicBool::new(true));
        let status = ready.clone();
        let provider = root
            .provide_checked(CHANGED, 1, move || {
                if status.load(Relaxed) {
                    ProviderAvailability::Ready
                } else {
                    ProviderAvailability::Unavailable {
                        reason: "offline".into(),
                    }
                }
            })
            .unwrap();
        let starts = Arc::new(AtomicUsize::new(0));
        let mut handles = vec![];
        for i in 0..count {
            let key = if i < affected {
                CHANGED
            } else if name == "pending" {
                MISSING
            } else {
                STABLE
            };
            let mut deps = vec![key.id()];
            if name == "wide" {
                deps.extend_from_slice(&extra);
            }
            let calls = starts.clone();
            handles.push(
                root.inject(deps, move |_, _| {
                    calls.fetch_add(1, Relaxed);
                    async { Ok(()) }
                })
                .unwrap(),
            );
        }
        runtime.settle().await;
        let initial = if name == "pending" { affected } else { count };
        let mut samples = vec![];
        for cycle in 1..=25 {
            let mut elapsed = 0;
            for up in [false, true] {
                let t = Instant::now();
                ready.store(up, Relaxed);
                provider.refresh().unwrap();
                runtime.settle().await;
                elapsed += t.elapsed().as_nanos();
                for (i, h) in handles.iter().enumerate() {
                    let active = if i < affected { up } else { name != "pending" };
                    assert_eq!(
                        h.state(),
                        if active {
                            FiberState::Active
                        } else {
                            FiberState::Pending
                        }
                    );
                }
                assert_eq!(
                    starts.load(Relaxed),
                    initial + affected * (cycle - usize::from(!up))
                );
            }
            if cycle > 4 {
                samples.push(elapsed);
            }
        }
        samples.sort_unstable();
        println!("{count} {name} {} ns", samples[samples.len() / 2]);
        runtime.shutdown().await.unwrap();
    }
}
