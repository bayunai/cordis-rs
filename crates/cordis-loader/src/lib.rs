//! 进程内静态插件 Loader：显式工厂目录、来源无关条目树与差分 reconcile。
//!
//! Core 仍只负责 Plugin、Fiber、Service、Effect 与生命周期。Loader 负责校验条目、
//! 构造插件，并仅对创建、删除、移动、启停或配置变化的节点做生命周期操作；无关 Entry
//! 保留原 Fiber、Context 与服务。声明式 Patch 与结构校验由 Loader 统一执行，文件编解码、来源目录及初始文件属于 Include。
//! 纯排序只更新快照/声明顺序，不重启 Fiber。不加载动态库、不提供 HTTP 管理接口。
//! [`PreparedExtension::volatile`] 可将配置划分为普通部分与热部分，后者通过只读
//! [`ConfigRef`] 原地提交完整快照，不重建 Active 插件的服务和 Effect。

//! 工厂以 `catalog.register(&definition, factory)` 登记。配置中的 `name` 仅寻址工厂，
//! 挂载、替换与批量卸载使用该工厂持有的 `PluginDefinition`，禁用条目也保留定义 ID。

mod catalog;
mod config;
mod config_control;
mod error;
mod fiber_events;
mod lifecycle_logs;
mod loader;
mod meta;
mod plugin;
mod prepared;
mod reconcile;
mod release;
mod snapshot;
mod source;
mod tree;
mod volatile;

pub use catalog::{
    ExtensionCatalog, ExtensionFactory, FactoryDescriptor, InjectionDescriptor,
    InjectionDescriptorInfo, IsolationDescriptor, IsolationDescriptorInfo,
};
pub use config::{
    CONFIG_VERSION, EntryField, EntryOptions, EntryPatch, EntryUpdate, ExtensionsConfig,
    GROUP_NAME, InjectConfig, IsolateConfig, IsolateValue, PatchIndex, PatchOrigin, PatchResult,
    apply_patches, compose_patches,
};
pub use config_control::{ConfigRevision, EntryConfigSnapshot};
pub use error::{ConfigFrame, ConfigIssue, ConfigProjectionError, LoaderError};
pub use loader::{
    ConfigTransaction, LOADER, Loader, LoaderControlError, LoaderEvent, LoaderSubtree,
    MovePersistence,
};
pub use meta::{ENTRY_LOCATION, EntryLocation};
pub use plugin::LoaderPlugin;
pub use prepared::PreparedExtension;
pub use snapshot::{EntryId, EntrySnapshot, LoaderSnapshot};
pub use source::{
    EntryTreeSource, FieldLocation, PatchSources, PositionResolver, SourceDocument, SourceError,
    SourceErrorKind, SourcePosition, SourceRevision,
};
pub use volatile::{ConfigClosed, ConfigRef, ConfigSnapshot, ConfigSubscription};

pub use schemars;
pub use toml;

cordis_core::plugin_definition!(
    /// Loader 插件的运行时定义。
    pub static PLUGIN_DEFINITION = "cordis.loader";
);
cordis_core::plugin_definition!(
    /// 内建分组的运行时定义。
    pub static GROUP_DEFINITION = "cordis.loader.group";
);
