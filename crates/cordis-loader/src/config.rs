//! 来源无关的 v3 EntryTree 配置合同；格式编解码由来源提供方负责。

pub(crate) mod edit;
mod patch;
mod validate;

pub use edit::EntryUpdate;
pub use patch::{
    EntryField, EntryPatch, PatchIndex, PatchOrigin, PatchResult, apply_patches, compose_patches,
};

use crate::error::LoaderError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const CONFIG_VERSION: u32 = 3;
pub const GROUP_NAME: &str = "cordis:group";

/// Loader 的完整持久化树。`extensions = []` 是唯一的空树写法。
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionsConfig {
    pub version: u32,
    pub extensions: Vec<EntryOptions>,
}

/// 条目配置中的依赖声明，外形与 DeepSeek `Inject` 对齐。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum InjectConfig {
    List(Vec<String>),
    Map(BTreeMap<String, toml::Value>),
}

/// 服务隔离声明：`true` 为独占标签，非空字符串为命名共享标签。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum IsolateValue {
    Flag(bool),
    Name(String),
}

/// `isolate = { logger = true }` / `{ logger = "team-ab" }`。
pub type IsolateConfig = BTreeMap<String, IsolateValue>;

/// 一个普通插件或内建 Group 节点。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntryOptions {
    /// 宿主拼接根 Include 时附带的来源，仅驻留内存。
    #[serde(skip)]
    pub patch_sources: crate::PatchSources,
    /// 所属 EntryTree 内唯一的本地 ID；Group 不建立独立命名空间。
    pub id: String,
    pub name: String,
    #[serde(default = "empty_table")]
    pub config: toml::Value,
    #[serde(default)]
    pub group: bool,
    #[serde(default)]
    pub disabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inject: Option<InjectConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolate: Option<IsolateConfig>,
}

fn empty_table() -> toml::Value {
    toml::Value::Table(toml::Table::new())
}

impl EntryOptions {
    pub fn new(id: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            patch_sources: Default::default(),
            id: id.into(),
            name: name.into(),
            config: empty_table(),
            group: false,
            disabled: false,
            inject: None,
            isolate: None,
        }
    }
    pub fn group(id: impl Into<String>, children: Vec<EntryOptions>) -> Result<Self, LoaderError> {
        Ok(Self {
            patch_sources: Default::default(),
            id: id.into(),
            name: GROUP_NAME.into(),
            config: toml::Value::try_from(children).map_err(|error| LoaderError::InvalidEntry {
                path: "<group>".into(),
                message: error.to_string(),
            })?,
            group: true,
            disabled: false,
            inject: None,
            isolate: None,
        })
    }
    pub fn with_config(mut self, config: toml::Value) -> Self {
        self.config = config;
        self
    }
    pub fn with_inject(mut self, inject: InjectConfig) -> Self {
        self.inject = Some(inject);
        self
    }
    pub fn with_isolate(mut self, isolate: IsolateConfig) -> Self {
        self.isolate = Some(isolate);
        self
    }
    pub fn children(&self) -> Result<Vec<EntryOptions>, LoaderError> {
        self.config
            .clone()
            .try_into()
            .map_err(|_| LoaderError::InvalidEntry {
                path: self.id.clone(),
                message: "Group config 必须是合法条目数组".into(),
            })
    }
    pub(crate) fn set_children(&mut self, children: Vec<EntryOptions>) -> Result<(), LoaderError> {
        self.config = toml::Value::try_from(children).map_err(|_| LoaderError::InvalidEntry {
            path: self.id.clone(),
            message: "无法表示 Group 子条目".into(),
        })?;
        Ok(())
    }
}
