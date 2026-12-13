use super::{
    CONFIG_VERSION, EntryOptions, EntryUpdate, ExtensionsConfig, GROUP_NAME, InjectConfig,
    IsolateConfig,
    edit::{edit_entry, insert_entries},
};
use crate::{LoaderError, SourceError, SourceErrorKind};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// id 是所属 EntryTree 内的单段 ID；insert 无 id 表示向树根插入，有 id 则必须指向 Group。
/// 非插入 patch 只能覆盖已有条目字段，name 仅作 Factory 身份校验。
#[derive(Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EntryPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<Vec<serde_json::Value>>")]
    pub insert: Option<Vec<EntryOptions>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<serde_json::Value>")]
    pub config: Option<toml::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<serde_json::Value>")]
    pub inject: Option<InjectConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<serde_json::Value>")]
    pub isolate: Option<IsolateConfig>,
}

impl ExtensionsConfig {
    /// 在空根上依次应用声明式补丁。
    pub fn from_patches(patches: &[EntryPatch]) -> Result<Self, SourceError> {
        apply_patches(
            &Self {
                version: CONFIG_VERSION,
                extensions: Vec::new(),
            },
            patches,
        )
    }
}

fn invalid(message: &'static str) -> SourceError {
    SourceError::new(SourceErrorKind::InvalidData, message)
}

/// 返回独立副本；依次执行并立即验证，不让被覆盖的非法输入潜伏到后面的 patch。
pub fn apply_patches(
    config: &ExtensionsConfig,
    patches: &[EntryPatch],
) -> Result<ExtensionsConfig, SourceError> {
    config.validate_structure()?;
    let mut next = config.clone();
    for patch in patches {
        if let Some(insert) = &patch.insert {
            if patch.config.is_some()
                || patch.disabled.is_some()
                || patch.group.is_some()
                || patch.inject.is_some()
                || patch.isolate.is_some()
            {
                return Err(invalid("插入 patch 不能同时覆盖条目字段"));
            }
            if patch.id.is_none() && patch.name.is_some() {
                return Err(invalid("根插入 patch 不接受 Factory 名称校验"));
            }
            if patch.name.as_deref().is_some_and(|name| name != GROUP_NAME) {
                return Err(invalid("插入 patch 的 Factory 名称与 Group 不一致"));
            }
            if !insert_entries(
                &mut next.extensions,
                patch.id.as_deref(),
                None,
                insert.clone(),
            )
            .map_err(|_| invalid("Group 子条目结构无效"))?
            {
                return Err(invalid("插入 patch 的目标 Group 不存在或无效"));
            }
        } else {
            let path = patch
                .id
                .as_deref()
                .ok_or_else(|| invalid("覆盖 patch 必须指定 id"))?;
            if path.is_empty() || path.contains(':') {
                return Err(invalid("patch 必须使用当前 EntryTree 内的单段 ID"));
            }
            let updated = edit_entry(&mut next.extensions, path, &mut |entry| {
                if patch.name.as_deref().is_some_and(|name| name != entry.name) {
                    return Err(LoaderError::InvalidEntry {
                        path: path.into(),
                        message: "patch 的 Factory 名称与目标不一致".into(),
                    });
                }
                EntryUpdate {
                    config: patch.config.clone(),
                    disabled: patch.disabled,
                    inject: patch.inject.clone().map(Some),
                    isolate: patch.isolate.clone().map(Some),
                }
                .apply_to(entry);
                if let Some(group) = patch.group {
                    entry.group = group;
                }
                Ok(())
            })
            .map_err(super::validate::structure_error)?;
            if !updated {
                return Err(invalid("patch 的目标条目不存在"));
            }
        }
        next.validate_structure()?;
    }
    Ok(next)
}
