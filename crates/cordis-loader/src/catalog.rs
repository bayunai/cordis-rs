//! 静态 Factory、可配置注入与服务隔离目录。

use crate::{
    PreparedExtension,
    config::{IsolateConfig, IsolateValue},
    error::{ConfigProjectionError, LoaderError, format_panic_message},
};
use cordis_core::{
    ConfigKey, Context, CoreError, IsolationLabel, PluginDefinition, ServiceId, ServiceKey,
};
use schemars::JsonSchema;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value as JsonValue;
use std::{
    collections::HashMap,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};

fn parse_config<T: DeserializeOwned>(config: &toml::Value, id: &str) -> Result<T, LoaderError> {
    // 只报告结构路径，避免自定义 Deserialize 的错误文本回显输入。
    serde_path_to_error::deserialize(config.clone()).map_err(|error| {
        use serde_path_to_error::Segment;
        let mut pointer = String::new();
        for segment in error.path() {
            match segment {
                Segment::Map { key } => {
                    pointer.push('/');
                    pointer.push_str(&key.replace('~', "~0").replace('/', "~1"));
                }
                Segment::Seq { index } => pointer.push_str(&format!("/{index}")),
                Segment::Enum { .. } | Segment::Unknown => break,
            }
        }
        LoaderError::invalid_config(format!("factory `{id}` config{pointer} 反序列化失败"))
    })
}

fn schema_descriptor<T: JsonSchema>(id: &'static str) -> Result<FactoryDescriptor, LoaderError> {
    let output = schemars::generate::SchemaSettings::default()
        .for_serialize()
        .into_generator()
        .into_root_schema_for::<T>();
    serde_json::to_value(schemars::schema_for!(T))
        .and_then(|schema| {
            Ok(FactoryDescriptor {
                id: id.into(),
                schema,
                resolved_schema: serde_json::to_value(output)?,
            })
        })
        .map_err(|error| LoaderError::FactorySchema {
            factory: id.into(),
            message: error.to_string(),
        })
}

type InjectionValidator = Arc<dyn Fn(&toml::Value) -> Result<(), String> + Send + Sync>;
type InjectionApplier = Arc<dyn Fn(Context, &toml::Value) -> Result<Context, String> + Send + Sync>;
type IsolateExclusive =
    Arc<dyn Fn(Context) -> Result<(Context, IsolationLabel), CoreError> + Send + Sync>;
type IsolateNamed =
    Arc<dyn Fn(Context, IsolationLabel) -> Result<Context, CoreError> + Send + Sync>;

/// 统一配置预备入口。普通和热配置插件均通过 Catalog 的 `register()` 登记。
///
/// `prepare` 完成业务校验并返回延迟构造结果；不得在准备阶段挂载资源或执行 `apply`。
pub trait ExtensionFactory: Send + Sync + 'static {
    type Config: DeserializeOwned + Serialize + JsonSchema + Send + Sync + 'static;
    fn id(&self) -> &'static str;
    fn prepare(&self, config: Self::Config) -> Result<PreparedExtension, LoaderError>;
}

pub(crate) trait ErasedExtensionFactory: Send + Sync {
    fn prepare(&self, config: &toml::Value) -> Result<PreparedExtension, LoaderError>;
    /// 反序列化并序列化为 JSON 投影（含 Serde 默认）；不调用业务 `prepare`。
    fn project(&self, config: &toml::Value) -> Result<JsonValue, ConfigProjectionError>;
    fn descriptor(&self, id: &'static str) -> Result<FactoryDescriptor, LoaderError>;
}
struct FactoryAdapter<F> {
    factory: F,
}

fn serialize_resolved<C: Serialize>(config: &C) -> Result<JsonValue, LoaderError> {
    // 自定义 Serialize 的错误与 panic 都不能将秘密值带出 Factory 边界。
    catch_unwind(AssertUnwindSafe(|| serde_json::to_value(config)))
        .map_err(|_| LoaderError::invalid_config("factory resolved config serialization panicked"))?
        .map_err(|_| LoaderError::invalid_config("factory resolved config serialization failed"))
}

impl<F: ExtensionFactory> ErasedExtensionFactory for FactoryAdapter<F> {
    fn prepare(&self, config: &toml::Value) -> Result<PreparedExtension, LoaderError> {
        let config = parse_config::<F::Config>(config, self.factory.id())?;
        // 保存本次实际解析的值，不能在查询时重新运行可能有状态的 Serde 默认函数。
        let resolved = serialize_resolved(&config)?;
        Ok(self.factory.prepare(config)?.with_resolved(resolved))
    }
    fn project(&self, config: &toml::Value) -> Result<JsonValue, ConfigProjectionError> {
        // 不携带 Serde 错误文本：自定义 Deserialize 可能将秘密输入拼入错误。
        let config: F::Config = config
            .clone()
            .try_into()
            .map_err(|_| ConfigProjectionError::InputInvalid)?;
        serialize_resolved(&config).map_err(ConfigProjectionError::Loader)
    }
    fn descriptor(&self, id: &'static str) -> Result<FactoryDescriptor, LoaderError> {
        schema_descriptor::<F::Config>(id)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FactoryDescriptor {
    pub id: String,
    pub schema: JsonValue,
    /// 序列化视图；处理 serde 的非对称字段重命名，运行值脱敏不得误用输入 Schema。
    pub resolved_schema: JsonValue,
}
#[derive(Clone)]
struct FactoryRecord {
    definition: PluginDefinition,
    factory: Arc<dyn ErasedExtensionFactory>,
    descriptor: FactoryDescriptor,
}

/// 编译期注册的注入项。对象形式 `inject` 的 TOML 值会被反序列化后写入关联 ConfigKey。
#[derive(Clone)]
pub struct InjectionDescriptor {
    id: &'static str,
    service: ServiceId,
    schema: Option<JsonValue>,
    validate: Option<InjectionValidator>,
    apply: Option<InjectionApplier>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct InjectionDescriptorInfo {
    pub id: String,
    pub schema: Option<JsonValue>,
}

impl InjectionDescriptor {
    pub fn required<T: Send + Sync + 'static>(id: &'static str, service: ServiceKey<T>) -> Self {
        Self {
            id,
            service: service.id(),
            schema: None,
            validate: None,
            apply: None,
        }
    }
    pub fn intercepted<S, C>(id: &'static str, service: ServiceKey<S>, config: ConfigKey<C>) -> Self
    where
        S: Send + Sync + 'static,
        C: DeserializeOwned + JsonSchema + Send + Sync + 'static,
    {
        let validate = Arc::new(|value: &toml::Value| {
            value
                .clone()
                .try_into::<C>()
                .map(|_: C| ())
                .map_err(|error| error.to_string())
        });
        let apply = Arc::new(move |context: Context, value: &toml::Value| {
            let value = value
                .clone()
                .try_into::<C>()
                .map_err(|error| error.to_string())?;
            context
                .intercept(config, value)
                .map_err(|error| error.to_string())
        });
        Self {
            id,
            service: service.id(),
            schema: Some(
                serde_json::to_value(schemars::schema_for!(C)).expect("JsonSchema serializes"),
            ),
            validate: Some(validate),
            apply: Some(apply),
        }
    }
    fn info(&self) -> InjectionDescriptorInfo {
        InjectionDescriptorInfo {
            id: self.id.into(),
            schema: self.schema.clone(),
        }
    }
}

/// 编译期登记的可隔离服务；TOML `isolate` 的键必须命中此处。
#[derive(Clone)]
pub struct IsolationDescriptor {
    id: &'static str,
    service: ServiceId,
    apply_exclusive: IsolateExclusive,
    apply_named: IsolateNamed,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IsolationDescriptorInfo {
    pub id: String,
    pub service: String,
}

impl IsolationDescriptor {
    pub fn new<T: Send + Sync + 'static>(id: &'static str, key: ServiceKey<T>) -> Self {
        Self {
            id,
            service: key.id(),
            apply_exclusive: Arc::new(move |context| context.isolate(key)),
            apply_named: Arc::new(move |context, label| context.isolate_with(key, label)),
        }
    }
    fn info(&self) -> IsolationDescriptorInfo {
        IsolationDescriptorInfo {
            id: self.id.into(),
            service: self.service.as_str().into(),
        }
    }
}

/// Loader 内命名隔离标签仓库：`(ServiceId, 标签名) → IsolationLabel`。
pub(crate) type NamedIsolationLabels = HashMap<(ServiceId, String), IsolationLabel>;

#[derive(Clone, Default)]
pub struct ExtensionCatalog {
    factories: HashMap<&'static str, FactoryRecord>,
    injections: HashMap<&'static str, InjectionDescriptor>,
    isolations: HashMap<&'static str, IsolationDescriptor>,
}

impl ExtensionCatalog {
    pub fn new() -> Self {
        Self::default()
    }
    /// 将配置名称绑定到显式插件定义；多个工厂可以共享同一定义。
    /// 定义的显示名称不参与寻址或身份比较，克隆 Catalog 保留已登记的身份。
    pub fn register<F: ExtensionFactory>(
        &mut self,
        definition: &PluginDefinition,
        factory: F,
    ) -> Result<(), LoaderError> {
        let id = catch_unwind(AssertUnwindSafe(|| factory.id())).map_err(|payload| {
            LoaderError::FactoryPanic {
                message: format_panic_message("extension factory id", payload),
            }
        })?;
        if self.factories.contains_key(id) {
            return Err(LoaderError::DuplicateFactory { id: id.into() });
        }
        let factory: Arc<dyn ErasedExtensionFactory> = Arc::new(FactoryAdapter { factory });
        let descriptor =
            catch_unwind(AssertUnwindSafe(|| factory.descriptor(id))).map_err(|payload| {
                LoaderError::FactoryPanic {
                    message: format_panic_message("extension factory schema", payload),
                }
            })??;
        self.factories.insert(
            id,
            FactoryRecord {
                definition: definition.clone(),
                factory,
                descriptor,
            },
        );
        Ok(())
    }
    pub fn register_injection(
        &mut self,
        descriptor: InjectionDescriptor,
    ) -> Result<(), LoaderError> {
        if self.injections.contains_key(descriptor.id) {
            return Err(LoaderError::DuplicateInjection {
                id: descriptor.id.into(),
            });
        }
        self.injections.insert(descriptor.id, descriptor);
        Ok(())
    }
    pub fn register_isolation(
        &mut self,
        descriptor: IsolationDescriptor,
    ) -> Result<(), LoaderError> {
        if self.isolations.contains_key(descriptor.id) {
            return Err(LoaderError::DuplicateIsolation {
                id: descriptor.id.into(),
            });
        }
        if let Some(existing) = self
            .isolations
            .values()
            .find(|existing| existing.service == descriptor.service)
        {
            return Err(LoaderError::DuplicateIsolationService {
                service: descriptor.service.as_str().into(),
                registered: existing.id.into(),
                attempted: descriptor.id.into(),
            });
        }
        self.isolations.insert(descriptor.id, descriptor);
        Ok(())
    }
    /// 工厂的插件定义；工厂名称只用于配置寻址。
    pub fn definition(&self, id: &str) -> Option<&PluginDefinition> {
        self.factories.get(id).map(|record| &record.definition)
    }
    pub(crate) fn get(&self, id: &str) -> Option<&Arc<dyn ErasedExtensionFactory>> {
        self.factories.get(id).map(|record| &record.factory)
    }
    /// 对已登记 Factory 执行 `prepare`；用于表单提交在写回前的校验，不修改树。
    pub fn prepare(
        &self,
        factory: &str,
        config: &toml::Value,
    ) -> Result<PreparedExtension, LoaderError> {
        let factory = self
            .get(factory)
            .ok_or_else(|| LoaderError::UnknownFactory {
                instance: String::new(),
                factory: factory.into(),
            })?;
        catch_unwind(AssertUnwindSafe(|| factory.prepare(config))).map_err(|payload| {
            LoaderError::FactoryPanic {
                message: format_panic_message("extension factory prepare", payload),
            }
        })?
    }

    /// 类型投影（含 Serde 默认）；不调用业务 `prepare`，不修改树。
    pub fn project(
        &self,
        factory: &str,
        config: &toml::Value,
    ) -> Result<JsonValue, ConfigProjectionError> {
        let factory = self
            .get(factory)
            .ok_or_else(|| LoaderError::UnknownFactory {
                instance: String::new(),
                factory: factory.into(),
            })?;
        catch_unwind(AssertUnwindSafe(|| factory.project(config))).map_err(|_| {
            LoaderError::FactoryPanic {
                message: "extension factory project panicked".into(),
            }
        })?
    }
    pub fn contains(&self, id: &str) -> bool {
        self.factories.contains_key(id)
    }
    pub fn factories(&self) -> Result<Vec<FactoryDescriptor>, LoaderError> {
        let mut values = self
            .factories
            .values()
            .map(|record| record.descriptor.clone())
            .collect::<Vec<_>>();
        values.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(values)
    }
    pub fn injections(&self) -> Vec<InjectionDescriptorInfo> {
        let mut values = self
            .injections
            .values()
            .map(InjectionDescriptor::info)
            .collect::<Vec<_>>();
        values.sort_by(|left, right| left.id.cmp(&right.id));
        values
    }
    pub fn isolations(&self) -> Vec<IsolationDescriptorInfo> {
        let mut values = self
            .isolations
            .values()
            .map(IsolationDescriptor::info)
            .collect::<Vec<_>>();
        values.sort_by(|left, right| left.id.cmp(&right.id));
        values
    }
    pub(crate) fn validate_injection(
        &self,
        id: &str,
        value: Option<&toml::Value>,
        entry: &str,
    ) -> Result<(), LoaderError> {
        let Some(descriptor) = self.injections.get(id) else {
            return Err(LoaderError::UnknownInjection {
                entry: entry.into(),
                injection: id.into(),
            });
        };
        if value.is_some() && descriptor.apply.is_none() {
            return Err(LoaderError::InjectionNotConfigurable {
                entry: entry.into(),
                injection: id.into(),
            });
        }
        if let (Some(value), Some(validate)) = (value, &descriptor.validate) {
            validate(value).map_err(|message| LoaderError::InvalidInjectionConfig {
                entry: entry.into(),
                injection: id.into(),
                message,
            })?;
        }
        Ok(())
    }
    pub(crate) fn validate_isolation(&self, id: &str, entry: &str) -> Result<(), LoaderError> {
        if self.isolations.contains_key(id) {
            Ok(())
        } else {
            Err(LoaderError::UnknownIsolation {
                entry: entry.into(),
                isolation: id.into(),
            })
        }
    }
    pub(crate) fn resolve_injections(
        &self,
        inject: Option<&crate::config::InjectConfig>,
        entry: &str,
        context: Context,
    ) -> Result<(Context, Vec<ServiceId>), LoaderError> {
        let Some(inject) = inject else {
            return Ok((context, Vec::new()));
        };
        let mut context = context;
        let mut dependencies = Vec::new();
        let values: Vec<(&str, Option<&toml::Value>)> = match inject {
            crate::config::InjectConfig::List(ids) => {
                ids.iter().map(|id| (id.as_str(), None)).collect()
            }
            crate::config::InjectConfig::Map(map) => map
                .iter()
                .map(|(id, value)| (id.as_str(), Some(value)))
                .collect(),
        };
        for (id, value) in values {
            let descriptor =
                self.injections
                    .get(id)
                    .ok_or_else(|| LoaderError::UnknownInjection {
                        entry: entry.into(),
                        injection: id.into(),
                    })?;
            if let Some(value) = value {
                let apply = descriptor.apply.as_ref().ok_or_else(|| {
                    LoaderError::InjectionNotConfigurable {
                        entry: entry.into(),
                        injection: id.into(),
                    }
                })?;
                context = apply(context, value).map_err(|message| {
                    LoaderError::InvalidInjectionConfig {
                        entry: entry.into(),
                        injection: id.into(),
                        message,
                    }
                })?;
            }
            if !dependencies.contains(&descriptor.service) {
                dependencies.push(descriptor.service);
            }
        }
        Ok((context, dependencies))
    }

    /// 先应用 `isolate`（独占或命名共享），再由调用方继续 `resolve_injections`。
    pub(crate) fn resolve_isolations(
        &self,
        isolate: Option<&IsolateConfig>,
        entry: &str,
        context: Context,
        labels: &mut NamedIsolationLabels,
    ) -> Result<Context, LoaderError> {
        let Some(isolate) = isolate else {
            return Ok(context);
        };
        let mut context = context;
        for (id, value) in isolate {
            let descriptor =
                self.isolations
                    .get(id.as_str())
                    .ok_or_else(|| LoaderError::UnknownIsolation {
                        entry: entry.into(),
                        isolation: id.clone(),
                    })?;
            match value {
                IsolateValue::Flag(true) => {
                    let (next, _) = (descriptor.apply_exclusive)(context)
                        .map_err(|source| LoaderError::Runtime { source })?;
                    context = next;
                }
                IsolateValue::Flag(false) => {
                    return Err(LoaderError::InvalidEntry {
                        path: entry.into(),
                        message: format!("isolate.{id} 仅允许 true 或非空字符串"),
                    });
                }
                IsolateValue::Name(name) => {
                    if name.is_empty() {
                        return Err(LoaderError::InvalidEntry {
                            path: entry.into(),
                            message: format!("isolate.{id} 的命名标签不得为空"),
                        });
                    }
                    let key = (descriptor.service, name.clone());
                    let label = if let Some(label) = labels.get(&key) {
                        label.clone()
                    } else {
                        let (_, label) = (descriptor.apply_exclusive)(context.clone())
                            .map_err(|source| LoaderError::Runtime { source })?;
                        labels.insert(key, label.clone());
                        label
                    };
                    context = (descriptor.apply_named)(context, label)
                        .map_err(|source| LoaderError::Runtime { source })?;
                }
            }
        }
        Ok(context)
    }

    /// 收集目标树仍引用的命名标签键，供 reconcile 成功后清理。
    pub(crate) fn collect_named_isolation_refs(
        &self,
        isolate: Option<&IsolateConfig>,
        out: &mut std::collections::HashSet<(ServiceId, String)>,
    ) {
        let Some(isolate) = isolate else {
            return;
        };
        for (id, value) in isolate {
            if let IsolateValue::Name(name) = value
                && !name.is_empty()
                && let Some(descriptor) = self.isolations.get(id.as_str())
            {
                out.insert((descriptor.service, name.clone()));
            }
        }
    }
}
