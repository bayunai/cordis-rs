use super::{
    CONFIG_VERSION, EntryOptions, EntryUpdate, ExtensionsConfig, GROUP_NAME, InjectConfig,
    IsolateConfig,
    edit::{edit_entry, insert_entries},
};
use crate::{LoaderError, SourceError, SourceErrorKind};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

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

/// 来源序号从零开始，指向本次组合的完整有序补丁列表。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PatchOrigin {
    Source,
    Insert(usize),
    /// 字段覆盖，或由替换 Group 的 config 重新声明的子条目。
    Override(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum EntryField {
    Config,
    Disabled,
    Group,
    Inject,
    Isolate,
}

#[derive(Clone, Debug)]
struct EntryOrigin {
    declaration: PatchOrigin,
    parent: Option<String>,
    pointer: String,
    overrides: BTreeMap<EntryField, PatchOrigin>,
}

/// 条目声明与最终字段归属，索引不保存配置值。
#[derive(Clone, Debug)]
pub struct PatchIndex {
    entries: BTreeMap<String, EntryOrigin>,
}

impl PatchIndex {
    pub fn declaration(&self, id: &str) -> Option<PatchOrigin> {
        self.entries.get(id).map(|entry| entry.declaration)
    }

    pub(crate) fn frame(&self, id: &str) -> Option<(PatchOrigin, &str, Option<&str>)> {
        let entry = self.entries.get(id)?;
        Some((entry.declaration, &entry.pointer, entry.parent.as_deref()))
    }

    /// 未单独覆盖的字段归属条目声明；条目不存在时返回 None。
    pub fn field(&self, id: &str, field: EntryField) -> Option<PatchOrigin> {
        let entry = self.entries.get(id)?;
        Some(
            entry
                .overrides
                .get(&field)
                .copied()
                .unwrap_or(entry.declaration),
        )
    }

    /// 原文件或 Include 配置内的 JSON Pointer。字段以整项替换，子路径继承同一来源。
    pub fn field_pointer(&self, id: &str, field: EntryField) -> Option<String> {
        let entry = self.entries.get(id)?;
        let name = match field {
            EntryField::Config => "config",
            EntryField::Disabled => "disabled",
            EntryField::Group => "group",
            EntryField::Inject => "inject",
            EntryField::Isolate => "isolate",
        };
        match entry.overrides.get(&field) {
            Some(PatchOrigin::Override(i)) => Some(format!("/patches/{i}/{name}")),
            _ => Some(format!("{}/{name}", entry.pointer)),
        }
    }

    /// Group 整表替换时先注销原子树，再登记新子树，包括复用 ID 的条目。
    fn index_subtree(
        &mut self,
        entries: &[EntryOptions],
        origin: Option<PatchOrigin>,
        prefix: &str,
        parent: Option<&str>,
    ) -> Result<(), LoaderError> {
        for (i, entry) in entries.iter().enumerate() {
            let pointer = format!("{prefix}/{i}");
            if let Some(declaration) = origin {
                self.entries.insert(
                    entry.id.clone(),
                    EntryOrigin {
                        declaration,
                        parent: parent.map(str::to_owned),
                        pointer: pointer.clone(),
                        overrides: BTreeMap::new(),
                    },
                );
            } else {
                self.entries.remove(&entry.id);
            }
            if entry.group {
                self.index_subtree(
                    &entry.children()?,
                    origin,
                    &format!("{pointer}/config"),
                    Some(&entry.id),
                )?;
            }
        }
        Ok(())
    }

    fn record_fields(&mut self, id: &str, patch: &EntryPatch, position: usize) {
        let entry = self
            .entries
            .get_mut(id)
            .expect("validated entry missing from patch index");
        for (field, present) in [
            (EntryField::Config, patch.config.is_some()),
            (EntryField::Disabled, patch.disabled.is_some()),
            (EntryField::Group, patch.group.is_some()),
            (EntryField::Inject, patch.inject.is_some()),
            (EntryField::Isolate, patch.isolate.is_some()),
        ] {
            if present {
                entry
                    .overrides
                    .insert(field, PatchOrigin::Override(position));
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct PatchResult {
    pub config: ExtensionsConfig,
    pub index: PatchIndex,
}

impl ExtensionsConfig {
    /// 在空根上依次应用声明式补丁。
    pub fn from_patches(patches: &[EntryPatch]) -> Result<Self, SourceError> {
        Ok(Self::compose_patches(patches)?.config)
    }

    /// 在空根上应用声明式补丁并记录每个条目和字段的有效来源。
    pub fn compose_patches(patches: &[EntryPatch]) -> Result<PatchResult, SourceError> {
        compose_patches(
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
    Ok(compose_patches(config, patches)?.config)
}

/// 一次组合同时生成声明树和来源索引。每一步都校验，失败时不会发布部分结果。
pub fn compose_patches(
    config: &ExtensionsConfig,
    patches: &[EntryPatch],
) -> Result<PatchResult, SourceError> {
    config.validate_structure()?;
    let mut index = PatchIndex {
        entries: BTreeMap::new(),
    };
    index
        .index_subtree(
            &config.extensions,
            Some(PatchOrigin::Source),
            "/extensions",
            None,
        )
        .map_err(super::validate::structure_error)?;
    let mut next = config.clone();
    for (position, patch) in patches.iter().enumerate() {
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
            index
                .index_subtree(
                    insert,
                    Some(PatchOrigin::Insert(position)),
                    &format!("/patches/{position}/insert"),
                    patch.id.as_deref(),
                )
                .map_err(super::validate::structure_error)?;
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
                if patch.config.is_some() && entry.group {
                    index.index_subtree(&entry.children()?, None, "", None)?;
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
                if patch.config.is_some() && entry.group {
                    index.index_subtree(
                        &entry.children()?,
                        Some(PatchOrigin::Override(position)),
                        &format!("/patches/{position}/config"),
                        Some(path),
                    )?;
                }
                index.record_fields(path, patch, position);
                Ok(())
            })
            .map_err(super::validate::structure_error)?;
            if !updated {
                return Err(invalid("patch 的目标条目不存在"));
            }
        }
        next.validate_structure()?;
    }
    Ok(PatchResult {
        config: next,
        index,
    })
}
