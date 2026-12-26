//! 已解析服务与执行 Scope 的绑定，以及资源释放的等待关系。

use super::{Registry, RegistryState, provider::ProviderRevision};
use crate::service::resolver::resolve_provider;
use crate::{Context, CoreError, ServiceId, Services, effect::EffectScope};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

pub(crate) struct DependencyBinding {
    consumer: EffectScope,
    providers: Vec<(u64, EffectScope)>,
}

impl Registry {
    /// 同锁解析并登记绑定；调用方须先为 consumer 持有执行屏障。
    pub(crate) fn bind_dependencies(
        &self,
        context: &Context,
        deps: &[ServiceId],
        consumer: &EffectScope,
    ) -> Result<Option<(Vec<ProviderRevision>, Services)>, CoreError> {
        let mut state = self.state.lock().map_err(|_| CoreError::ContextDisposed)?;
        if consumer.is_disposed() {
            return Err(CoreError::ContextDisposed);
        }
        let mut values = HashMap::new();
        let mut revisions = Vec::new();
        let mut providers = Vec::new();
        for key in deps {
            let Some(provider) = resolve_provider(&state, context, *key) else {
                return Ok(None);
            };
            values.insert(*key, provider.value.clone());
            revisions.push(ProviderRevision {
                id: provider.id,
                availability_revision: provider.availability_revision,
            });
            if !providers.iter().any(|(id, _)| *id == provider.id) {
                providers.push((provider.id, provider.owner.clone()));
            }
        }
        if !providers.is_empty() {
            assert!(
                !state.bindings.contains_key(&consumer.id()),
                "execution already bound"
            );
            state.bindings.insert(
                consumer.id(),
                DependencyBinding {
                    consumer: consumer.clone(),
                    providers,
                },
            );
            // Candidate bindings change resource barriers throughout their owners' subtrees.
            // Validate the entire resulting graph, including newly introduced inherited edges.
            if let Some(scopes) = dependency_cycle(&state) {
                state.bindings.remove(&consumer.id());
                return Err(CoreError::DependencyCycle { scopes });
            }
        }
        Ok(Some((revisions, Services { values })))
    }

    /// 在 Provider 槽位被删除前关闭新绑定，并捕获必须先完成的消费者。
    pub(crate) fn retire_scope(self: &Arc<Self>, scope: &EffectScope) -> Vec<EffectScope> {
        let consumers = {
            let mut state = self.state.lock().expect("registry");
            for provider in state.providers.values_mut() {
                if scope.contains(&provider.owner) {
                    provider.retiring = true;
                }
            }
            waiting_consumers(&state, scope, true)
        };
        self.mark_dirty();
        consumers
    }

    pub(crate) fn release_bindings(self: &Arc<Self>, scope: &EffectScope) {
        let mut state = self.state.lock().expect("registry");
        state.bindings.remove(&scope.id());
        state
            .providers
            .retain(|_, provider| !provider.owner.ptr_eq(scope));
        state.effects.remove(&scope.id());
        drop(state);
    }

    /// 等待 target 的释放是否会反过来等待当前用户生命周期回调。
    pub(crate) fn check_lifecycle_wait(&self, target: &EffectScope) -> Result<(), CoreError> {
        let frames = crate::callback_context::current_lifecycle_scopes();
        if frames.is_empty() {
            return Ok(());
        };
        let state = self.state.lock().map_err(|_| CoreError::ContextDisposed)?;
        if let Some(current) = frames.iter().find(|scope| reaches(&state, target, scope)) {
            return Err(CoreError::LifecycleReentrant {
                scope: current.id(),
            });
        }
        Ok(())
    }
}

/// A consumer branch drains itself; other resource branches retain ancestor services.
fn waiting_consumers(
    state: &RegistryState,
    scope: &EffectScope,
    retiring_only: bool,
) -> Vec<EffectScope> {
    let mut consumer_owners = HashSet::new();
    collect_upstream_owners(state, scope, &mut consumer_owners, &mut Vec::new());
    let retiring = state
        .providers
        .values()
        .filter(|provider| provider.retiring)
        .map(|provider| provider.id)
        .collect::<HashSet<_>>();
    state
        .bindings
        .values()
        .filter(|binding| {
            binding.providers.iter().any(|(id, owner)| {
                (!retiring_only || retiring.contains(id))
                    && (scope.contains(owner)
                        || (owner.contains(scope) && !consumer_owners.contains(&owner.id())))
            })
        })
        .map(|binding| (binding.consumer.id(), binding.consumer.clone()))
        .collect::<HashMap<_, _>>()
        .into_values()
        .collect()
}

/// Direct and transitive consumers are drainable branches of their upstream providers.
fn collect_upstream_owners<'a>(
    state: &'a RegistryState,
    scope: &'a EffectScope,
    owners: &mut HashSet<u64>,
    pending: &mut Vec<&'a EffectScope>,
) {
    owners.clear();
    pending.push(scope);
    while let Some(current) = pending.pop() {
        // 每轮执行以消费 Scope ID 登记；子资源也继承祖先的消费关系。
        for id in std::iter::once(current.id()).chain(current.ancestor_ids()) {
            let Some(binding) = state.bindings.get(&id) else {
                continue;
            };
            for (_, owner) in &binding.providers {
                if owners.insert(owner.id()) {
                    pending.push(owner);
                }
            }
        }
    }
}

fn reaches(state: &RegistryState, start: &EffectScope, target: &EffectScope) -> bool {
    let mut pending = vec![start.clone()];
    let mut visited = HashSet::new();
    while let Some(scope) = pending.pop() {
        if !visited.insert(scope.id()) {
            continue;
        }
        if scope.contains(target) {
            return true;
        }
        pending.extend(waiting_consumers(state, &scope, false));
    }
    false
}

/// 只在本次判环期间按 Provider 所属 Scope 汇总消费者。
fn wait_graph(state: &RegistryState) -> HashMap<u64, Vec<u64>> {
    let mut scopes = state
        .effects
        .values()
        .map(|effect| (effect.scope.id(), &effect.scope))
        .collect::<HashMap<_, _>>();
    let mut consumers: HashMap<u64, Vec<u64>> = HashMap::new();
    for binding in state.bindings.values() {
        let id = binding.consumer.id();
        scopes.insert(id, &binding.consumer);
        for (_, owner) in &binding.providers {
            scopes.insert(owner.id(), owner);
            consumers.entry(owner.id()).or_default().push(id);
        }
    }

    let mut edges: HashMap<_, Vec<u64>> = scopes.keys().map(|&id| (id, Vec::new())).collect();
    let mut upstream = HashSet::new();
    let mut pending = Vec::new();
    for (&id, &scope) in &scopes {
        // 自身和所有在图中的祖先都要等待本 Scope 提供的服务被消费完毕。
        let direct = consumers.get(&id).map(Vec::as_slice).unwrap_or_default();
        edges.get_mut(&id).expect("scope").extend_from_slice(direct);
        for ancestor in scope.ancestor_ids() {
            if let Some(next) = edges.get_mut(&ancestor) {
                next.push(id);
                next.extend_from_slice(direct);
            }
        }

        // 祖先的服务还保护其他资源分支。直接或传递消费该服务的分支可自行释放。
        if scope
            .ancestor_ids()
            .any(|parent| consumers.contains_key(&parent))
        {
            collect_upstream_owners(state, scope, &mut upstream, &mut pending);
            let next = edges.get_mut(&id).expect("scope");
            for parent in scope.ancestor_ids() {
                if let Some(users) = consumers.get(&parent)
                    && !upstream.contains(&parent)
                {
                    next.extend_from_slice(users);
                }
            }
        }
    }
    for next in edges.values_mut() {
        next.sort_unstable();
        next.dedup();
    }
    edges
}

/// Adding one binding can introduce an inherited cycle away from that binding's owner.
fn dependency_cycle(state: &RegistryState) -> Option<Vec<u64>> {
    let edges = wait_graph(state);
    fn visit(
        id: u64,
        edges: &HashMap<u64, Vec<u64>>,
        done: &mut HashSet<u64>,
        path: &mut Vec<u64>,
    ) -> Option<Vec<u64>> {
        if let Some(index) = path.iter().position(|value| *value == id) {
            let mut cycle = path[index..].to_vec();
            cycle.push(id);
            return Some(cycle);
        }
        if !done.insert(id) {
            return None;
        }
        path.push(id);
        for next in &edges[&id] {
            if let Some(cycle) = visit(*next, edges, done, path) {
                return Some(cycle);
            }
        }
        path.pop();
        None
    }
    let mut done = HashSet::new();
    for id in edges.keys() {
        if let Some(cycle) = visit(*id, &edges, &mut done, &mut Vec::new()) {
            return Some(cycle);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn wait_graph_preserves_inherited_edges_and_consumer_exemptions() {
        let registry = Registry::new();
        let root = EffectScope::root(tokio::runtime::Handle::current());
        let resource = root.child_named("unregistered").child_named("resource");
        let consumer = root.child_named("consumer");
        let nested = consumer.child_named("nested");
        let other = EffectScope::root(tokio::runtime::Handle::current());
        for scope in [&resource, &nested] {
            registry
                .register_effect(
                    scope.id(),
                    scope.name().to_owned(),
                    scope.parent_id(),
                    None,
                    None,
                    scope,
                )
                .unwrap();
        }
        let mut state = registry.state.lock().unwrap();
        state.bindings.insert(
            consumer.id(),
            DependencyBinding {
                consumer: consumer.clone(),
                providers: vec![(1, root.clone()), (2, root.clone())],
            },
        );
        state.bindings.insert(
            other.id(),
            DependencyBinding {
                consumer: other.clone(),
                providers: vec![(3, consumer.clone())],
            },
        );

        let graph = wait_graph(&state);
        assert_eq!(graph[&resource.id()], [consumer.id()]);
        assert_eq!(graph[&nested.id()], [other.id()]);
        assert!(dependency_cycle(&state).is_none());

        // 新消费者自身免于等待根服务的其他消费者，所在资源分支仍需等待。
        let child = resource.child_named("child");
        state.bindings.insert(
            child.id(),
            DependencyBinding {
                consumer: child.clone(),
                providers: vec![(1, root.clone())],
            },
        );
        let graph = wait_graph(&state);
        let scopes = [&root, &resource, &consumer, &nested, &other, &child];
        for scope in scopes {
            let mut expected = waiting_consumers(&state, scope, false)
                .iter()
                .map(EffectScope::id)
                .collect::<Vec<_>>();
            expected.extend(
                scopes
                    .into_iter()
                    .filter(|node| !scope.ptr_eq(node) && scope.contains(node))
                    .map(EffectScope::id),
            );
            expected.sort_unstable();
            expected.dedup();
            assert_eq!(graph[&scope.id()], expected);
        }
    }
}
