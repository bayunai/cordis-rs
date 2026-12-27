//! [`LoaderError`]：配置、工厂目录与编排失败契约。

use cordis_core::CoreError;
use std::any::Any;

/// 类型投影的输入不完整与执行故障必须分开处理。
///
/// 继承层可以缺少用户层补齐的必填字段，此时没有独立投影。序列化故障、
/// 用户实现的 panic、未知 Factory 和 Loader 关闭则不是“缺少投影”，必须报告。
/// 错误不携带配置值或用户自定义 Serde 错误文本。
#[derive(Debug, Clone, thiserror::Error)]
pub enum ConfigProjectionError {
    #[error("配置无法独立解析为 Factory 输入类型")]
    InputInvalid,
    #[error(transparent)]
    Loader(#[from] LoaderError),
    #[error("Loader 已关闭，无法投影配置")]
    LoaderUnavailable,
}

/// 将扩展边界捕获到的 panic 转换为可诊断、但不泄漏非字符串载荷的错误文本。
pub(crate) fn format_panic_message(boundary: &str, payload: Box<dyn Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        format!("{boundary} panicked: {message}")
    } else if let Some(message) = payload.downcast_ref::<String>() {
        format!("{boundary} panicked: {message}")
    } else {
        format!("{boundary} panicked")
    }
}

/// 一层条目的声明位置，独立于其字段的最终覆盖来源。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigFrame {
    pub entry: crate::EntryId,
    pub location: crate::FieldLocation,
}

/// 相对插件 config 的字段错误。message 只写校验规则，不含输入值。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigIssue {
    pub pointer: String,
    pub message: String,
    pub location: Option<crate::FieldLocation>,
    /// 从当前条目向外依次列出有来源的 Group 和 Include。
    pub frames: Vec<ConfigFrame>,
}

impl std::fmt::Display for ConfigIssue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(location) = &self.location {
            write!(f, "{location} ")?;
        }
        write!(f, "config{} {}", self.pointer, self.message)?;
        for frame in &self.frames {
            write!(f, "\n    由 {} 声明于 {}", frame.entry, frame.location)?;
        }
        Ok(())
    }
}

/// Loader 公开失败类型。
///
/// 配置与构造错误发生在变更之前；生命周期错误表示至少一步编排已经提交。
#[derive(Debug, Clone, thiserror::Error)]
pub enum LoaderError {
    #[error("无法生成配置控制面的树实例标识")]
    ConfigIdentityUnavailable,
    #[error("配置来源失败: {source}")]
    Source {
        #[from]
        source: crate::SourceError,
    },
    #[error("不支持的配置版本 {found}，当前仅支持 3")]
    UnsupportedVersion { found: u32 },
    #[error("条目 {path} 重复")]
    DuplicateEntry { path: String },
    #[error("条目 {path} 无效: {message}")]
    InvalidEntry { path: String, message: String },
    #[error("实例 {instance} 引用未注册工厂 {factory}")]
    UnknownFactory { instance: String, factory: String },
    #[error("注入描述符 {id} 已注册")]
    DuplicateInjection { id: String },
    #[error("隔离描述符 {id} 已注册")]
    DuplicateIsolation { id: String },
    #[error("隔离服务 {service} 已由描述符 {registered} 注册，不能再注册为 {attempted}")]
    DuplicateIsolationService {
        service: String,
        registered: String,
        attempted: String,
    },
    #[error("条目 {entry} 引用未知注入服务 {injection}")]
    UnknownInjection { entry: String, injection: String },
    #[error("条目 {entry} 引用未知隔离服务 {isolation}")]
    UnknownIsolation { entry: String, isolation: String },
    #[error("条目 {entry} 为不可拦截的服务 {injection} 提供了配置")]
    InjectionNotConfigurable { entry: String, injection: String },
    #[error("条目 {entry} 的注入配置 {injection} 无效: {message}")]
    InvalidInjectionConfig {
        entry: String,
        injection: String,
        message: String,
    },
    #[error("工厂 {id} 已注册")]
    DuplicateFactory { id: String },
    #[error("工厂 {factory} 的配置 Schema 无法生成: {message}")]
    FactorySchema { factory: String, message: String },
    #[error("实例 {instance} 不允许更换工厂：{from} → {to}")]
    FactoryChanged {
        instance: String,
        from: String,
        to: String,
    },
    #[error("实例 {instance} 不存在")]
    UnknownInstance { instance: String },
    #[error("插件配置无效: {issue}")]
    InvalidConfig { issue: Box<ConfigIssue> },
    #[error("实例 {instance}（工厂 {factory}）构造失败: {source}")]
    PluginBuild {
        instance: String,
        factory: String,
        source: Box<LoaderError>,
    },
    #[error("工厂边界 panic: {message}")]
    FactoryPanic { message: String },
    #[error("实例 {instance} 生命周期失败: {source}")]
    Lifecycle {
        instance: String,
        #[source]
        source: CoreError,
    },
    #[error("运行时错误: {source}")]
    Runtime {
        #[source]
        source: CoreError,
    },
    #[error("内存树没有可重载的配置来源")]
    NoConfigSource,
    #[error("Loader reconcile 正在执行；同一时刻只允许一个编排操作")]
    ReconcileBusy,
    #[error("实例 {instance} 在热配置提交前已离开原 Active Fiber")]
    HotConfigStale { instance: String },
    #[error("Loader reconcile 协调器异常终止: {reason}")]
    ReconcileAborted { reason: String },
    #[error("配置来源已被其他树附着: {source_id}")]
    DuplicateSubtreeSource { source_id: String },
    #[error("配置来源形成祖先循环引用: {source_id}")]
    SourceCycle { source_id: String },
    #[error("当前 Context 缺少 Loader 条目位置元数据")]
    EntryLocationMissing,
}

impl LoaderError {
    /// 可隔离的业务挂载/清理失败；协调器或运行环境失效不能当作条目失败处理。
    pub fn is_entry_lifecycle_failure(&self) -> bool {
        matches!(
            self,
            Self::Lifecycle {
                source: CoreError::PluginApply(_) | CoreError::DisposeFailed { .. },
                ..
            }
        )
    }

    /// 工厂在准备或构造阶段报告的配置错误。
    pub fn invalid_config(message: impl Into<String>) -> Self {
        Self::invalid_config_at(std::iter::empty::<&str>(), message)
    }

    /// 路径按原始字段名及十进制数组下标分段，自动转义 JSON Pointer。
    pub fn invalid_config_at(
        path: impl IntoIterator<Item = impl AsRef<str>>,
        message: impl Into<String>,
    ) -> Self {
        Self::InvalidConfig {
            issue: Box::new(ConfigIssue {
                pointer: field_pointer(path),
                message: message.into(),
                location: None,
                frames: Vec::new(),
            }),
        }
    }
}

pub(crate) fn field_pointer(path: impl IntoIterator<Item = impl AsRef<str>>) -> String {
    let mut pointer = String::new();
    for part in path {
        pointer.push('/');
        pointer.push_str(&part.as_ref().replace('~', "~0").replace('/', "~1"));
    }
    pointer
}
