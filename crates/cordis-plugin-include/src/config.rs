use cordis_loader::{EntryOptions, EntryPatch, SourceError, SourceErrorKind};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// 显式文件来源。initial 仅在首次读取确认为文件不存在时使用，不修复非法已有文件。
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct IncludeConfig {
    pub path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<Vec<serde_json::Value>>")]
    #[schemars(extend("writeOnly" = true))]
    pub initial: Option<Vec<EntryOptions>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(extend("writeOnly" = true))]
    pub patches: Vec<EntryPatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_logs: Option<bool>,
}
impl IncludeConfig {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            initial: None,
            patches: Vec::new(),
            enable_logs: None,
        }
    }
    pub(crate) fn validate(&self) -> Result<(), SourceError> {
        if self.path.as_os_str().is_empty() {
            return Err(SourceError::new(
                SourceErrorKind::InvalidData,
                "Include 路径不能为空",
            ));
        }
        Ok(())
    }
}
