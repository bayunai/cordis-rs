//! 并行 / 串行 / 瀑布分发。
//!
//! 执行已选中的监听器；事件不控制、不回滚 Core 生命周期。

use crate::{
    Context, CoreError,
    callback_context::{EVENT_SCOPES, current_lifecycle_scopes},
    effect::{EffectScope, ExecutionGuard},
    registry::Registry,
};
use crate::{EventListenerError, error::format_panic_message};
use futures_util::{FutureExt, future::join_all};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::{
    any::{Any, TypeId},
    sync::{Arc, atomic::Ordering},
};

use super::listener::{ErasedNext, EventHandlerKind, EventMode, ListenMeta};

struct Candidate {
    id: u64,
    owner: EffectScope,
    meta: ListenMeta,
}

impl Candidate {
    fn new(listener: &super::listener::EventListener) -> Self {
        Self {
            id: listener.id,
            owner: listener.context.inner.scope.clone(),
            meta: listener.meta.clone(),
        }
    }

    fn scopes(&self) -> Vec<EffectScope> {
        let mut scopes = current_lifecycle_scopes();
        scopes.push(self.owner.clone());
        scopes
    }

    fn matches(&self, payload: &(dyn Any + Send + Sync)) -> Result<bool, CoreError> {
        if self.meta.removed.load(Ordering::Acquire) || self.owner.is_disposed() {
            return Ok(false);
        }
        if self.meta.filter.is_none() {
            return Ok(true);
        }
        let Ok(_guard) = self.owner.begin_execution() else {
            return Ok(false);
        };
        EVENT_SCOPES.sync_scope(self.scopes(), || {
            Registry::apply_filter(&self.meta.filter, payload)
        })
    }

    // 过滤与真正执行之间可能发生退订或卸载。once 与显式退订竞争同一标志。
    fn enter(&self, registry: &Registry, event: &'static str) -> Option<ExecutionGuard> {
        let guard = self.owner.begin_execution().ok()?;
        if self.meta.once {
            if self.meta.removed.swap(true, Ordering::AcqRel) {
                return None;
            }
            registry.unsubscribe_event(event, self.id);
        } else if self.meta.removed.load(Ordering::Acquire) {
            return None;
        }
        Some(guard)
    }
}

fn listener_failure(
    listener_id: u64,
    result: std::thread::Result<Result<(), CoreError>>,
) -> Option<EventListenerError> {
    let error = match result {
        Ok(Ok(())) => return None,
        Ok(Err(error)) => error,
        Err(payload) => CoreError::EventListener(format_panic_message("event listener", payload)),
    };
    Some(EventListenerError {
        listener_id,
        error: Box::new(error),
    })
}

fn dispatch_result(
    event: &'static str,
    mode: EventMode,
    errors: Vec<EventListenerError>,
) -> Result<(), CoreError> {
    if errors.is_empty() {
        Ok(())
    } else {
        Err(CoreError::EventDispatchFailed {
            event,
            mode,
            errors,
        })
    }
}

impl Registry {
    pub(crate) fn emit_event(
        &self,
        context: &Context,
        event_id: &'static str,
        type_id: TypeId,
        payload: &(dyn Any + Send + Sync),
    ) -> Result<(), CoreError> {
        let selected = {
            let mut state = self.state.lock().map_err(|_| CoreError::ContextDisposed)?;
            Self::lock_event_contract(&mut state, event_id, EventMode::Observe, type_id, None)?;
            let matched =
                Self::select_matching_listeners(&state, event_id, context, EventMode::Observe)?;
            matched
                .into_iter()
                .map(|listener| {
                    let EventHandlerKind::Observe(handler) = &listener.kind else {
                        unreachable!();
                    };
                    (Candidate::new(listener), handler.clone())
                })
                .collect::<Vec<_>>()
        };
        let mut errors = Vec::new();
        for (candidate, handler) in selected {
            match candidate.matches(payload) {
                Ok(false) => continue,
                Ok(true) => {}
                Err(error) if errors.is_empty() => return Err(error),
                Err(error) => {
                    // 过滤失败仍立即中止，同时保留之前已发生的监听器错误。
                    errors.push(EventListenerError {
                        listener_id: candidate.id,
                        error: Box::new(error),
                    });
                    break;
                }
            }
            let Some(_guard) = candidate.enter(self, event_id) else {
                continue;
            };
            let result = EVENT_SCOPES.sync_scope(candidate.scopes(), || {
                catch_unwind(AssertUnwindSafe(|| handler(payload)))
            });
            if let Some(error) = listener_failure(candidate.id, result) {
                errors.push(error);
            }
        }
        dispatch_result(event_id, EventMode::Observe, errors)
    }

    pub(crate) async fn waterfall_event<T: Send + Sync + 'static>(
        self: &Arc<Self>,
        context: Context,
        event_id: &'static str,
        value: T,
    ) -> Result<T, CoreError> {
        let type_id = TypeId::of::<T>();
        let payload_box: Box<dyn Any + Send + Sync> = Box::new(value);
        let selected = {
            let mut state = self.state.lock().map_err(|_| CoreError::ContextDisposed)?;
            Self::lock_event_contract(&mut state, event_id, EventMode::Waterfall, type_id, None)?;
            let matched =
                Self::select_matching_listeners(&state, event_id, &context, EventMode::Waterfall)?;
            matched
                .into_iter()
                .map(|listener| {
                    let EventHandlerKind::Waterfall(handler) = &listener.kind else {
                        unreachable!();
                    };
                    (Candidate::new(listener), handler.clone())
                })
                .collect::<Vec<_>>()
        };

        let mut next: ErasedNext = Box::new(|boxed| Box::pin(async move { Ok(boxed) }));
        for (candidate, handler) in selected.into_iter().rev() {
            let prev = next;
            let registry = self.clone();
            next = Box::new(move |boxed| {
                Box::pin(async move {
                    if !candidate.matches(boxed.as_ref())? {
                        return prev(boxed).await;
                    }
                    let Some(_guard) = candidate.enter(&registry, event_id) else {
                        return prev(boxed).await;
                    };
                    EVENT_SCOPES
                        .scope(
                            candidate.scopes(),
                            async move { handler(boxed, prev).await },
                        )
                        .await
                })
            });
        }
        let boxed = next(payload_box).await?;
        boxed
            .downcast::<T>()
            .map(|value| *value)
            .map_err(|_| CoreError::EventTypeMismatch { event: event_id })
    }

    pub(crate) async fn serial_event<T: Send + Sync + 'static, R: Send + Sync + 'static>(
        &self,
        context: &Context,
        event_id: &'static str,
        payload: &T,
    ) -> Result<Option<R>, CoreError> {
        let selected = {
            let mut state = self.state.lock().map_err(|_| CoreError::ContextDisposed)?;
            Self::lock_event_contract(
                &mut state,
                event_id,
                EventMode::Serial,
                TypeId::of::<T>(),
                Some(TypeId::of::<R>()),
            )?;
            let matched =
                Self::select_matching_listeners(&state, event_id, context, EventMode::Serial)?;
            matched
                .into_iter()
                .map(|listener| {
                    let EventHandlerKind::Serial(handler) = &listener.kind else {
                        unreachable!();
                    };
                    (Candidate::new(listener), handler.clone())
                })
                .collect::<Vec<_>>()
        };
        for (candidate, handler) in selected {
            if !candidate.matches(payload)? {
                continue;
            }
            let Some(_guard) = candidate.enter(self, event_id) else {
                continue;
            };
            match EVENT_SCOPES
                .scope(candidate.scopes(), async { handler.invoke(payload).await })
                .await
                .map_err(|error| match error {
                    CoreError::EventListener(_) => error,
                    other => CoreError::EventListener(other.to_string()),
                })? {
                Some(boxed) => {
                    let answer = boxed
                        .downcast::<R>()
                        .map_err(|_| CoreError::EventTypeMismatch { event: event_id })?;
                    return Ok(Some(*answer));
                }
                None => continue,
            }
        }
        Ok(None)
    }

    pub(crate) async fn parallel_event(
        &self,
        context: &Context,
        event_id: &'static str,
        type_id: TypeId,
        payload: &(dyn Any + Send + Sync),
    ) -> Result<(), CoreError> {
        let selected = {
            let mut state = self.state.lock().map_err(|_| CoreError::ContextDisposed)?;
            Self::lock_event_contract(&mut state, event_id, EventMode::Parallel, type_id, None)?;
            let matched =
                Self::select_matching_listeners(&state, event_id, context, EventMode::Parallel)?;
            matched
                .into_iter()
                .map(|listener| {
                    let EventHandlerKind::Parallel(handler) = &listener.kind else {
                        unreachable!();
                    };
                    (Candidate::new(listener), handler.clone())
                })
                .collect::<Vec<_>>()
        };
        let mut eligible = Vec::new();
        for (candidate, handler) in selected {
            if candidate.matches(payload)? {
                eligible.push((candidate, handler));
            }
        }

        let results = join_all(eligible.into_iter().map(|(candidate, handler)| async move {
            let _guard = candidate.enter(self, event_id)?;
            let result = EVENT_SCOPES
                .scope(
                    candidate.scopes(),
                    AssertUnwindSafe(async { handler.invoke(payload).await }).catch_unwind(),
                )
                .await;
            listener_failure(candidate.id, result)
        }))
        .await;
        dispatch_result(
            event_id,
            EventMode::Parallel,
            results.into_iter().flatten().collect(),
        )
    }
}
