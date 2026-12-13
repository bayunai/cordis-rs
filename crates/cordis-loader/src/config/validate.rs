use super::{
    CONFIG_VERSION, EntryOptions, ExtensionsConfig, GROUP_NAME, InjectConfig, IsolateValue,
};
use crate::{ExtensionCatalog, LoaderError, SourceError, SourceErrorKind};
use std::collections::HashSet;

impl ExtensionsConfig {
    pub fn validate(&self, catalog: &ExtensionCatalog) -> Result<(), LoaderError> {
        ensure_version(self.version)?;
        validate_entries(&self.extensions, Some(catalog), &mut HashSet::new())
    }

    /// 仅校验条目树结构，来源错误不得携带 ID、配置正文或 Serde 错误载荷。
    pub fn validate_structure(&self) -> Result<(), SourceError> {
        ensure_version(self.version).map_err(structure_error)?;
        validate_entries(&self.extensions, None, &mut HashSet::new()).map_err(structure_error)
    }
}

/// 此处仅映射结构校验和树编辑产生的错误，不包含 Factory 或配置解析输入。
pub(super) fn structure_error(error: LoaderError) -> SourceError {
    let message = match error {
        LoaderError::UnsupportedVersion { .. } => "不支持的配置版本".into(),
        LoaderError::DuplicateEntry { .. } => "EntryTree 内条目 ID 重复".into(),
        LoaderError::InvalidEntry { message, .. } => message,
        _ => "条目结构无效".into(),
    };
    SourceError::new(SourceErrorKind::InvalidData, message)
}

fn validate_entries(
    entries: &[EntryOptions],
    catalog: Option<&ExtensionCatalog>,
    seen: &mut HashSet<String>,
) -> Result<(), LoaderError> {
    for entry in entries {
        let path = entry.id.clone();
        if entry.id.is_empty() || entry.id.contains(':') {
            return Err(LoaderError::InvalidEntry {
                path,
                message: "id 不得为空或包含 ':'".into(),
            });
        }
        if !seen.insert(entry.id.clone()) {
            return Err(LoaderError::DuplicateEntry { path });
        }
        if entry.name.is_empty() {
            return Err(LoaderError::InvalidEntry {
                path,
                message: "条目 Factory 名称不能为空".into(),
            });
        }
        if let Some(catalog) = catalog {
            validate_inject(entry, catalog, &path)?;
            validate_isolate(entry, catalog, &path)?;
        }
        if entry.group {
            if entry.name != GROUP_NAME {
                return Err(LoaderError::InvalidEntry {
                    path,
                    message: format!("Group 的 name 必须为 `{GROUP_NAME}`"),
                });
            }
            validate_entries(&entry.children()?, catalog, seen)?;
        } else if entry.name == GROUP_NAME {
            return Err(LoaderError::InvalidEntry {
                path,
                message: format!("`{GROUP_NAME}` 必须设置 group = true"),
            });
        } else if !entry.config.is_table() {
            return Err(LoaderError::InvalidEntry {
                path,
                message: "普通条目 config 必须是配置表".into(),
            });
        } else if catalog.is_some_and(|catalog| !catalog.contains(&entry.name)) {
            return Err(LoaderError::UnknownFactory {
                instance: path,
                factory: entry.name.clone(),
            });
        }
    }
    Ok(())
}

fn validate_inject(
    entry: &EntryOptions,
    catalog: &ExtensionCatalog,
    path: &str,
) -> Result<(), LoaderError> {
    let Some(inject) = &entry.inject else {
        return Ok(());
    };
    match inject {
        InjectConfig::List(ids) => {
            for id in ids {
                catalog.validate_injection(id, None, path)?;
            }
        }
        InjectConfig::Map(values) => {
            for (id, value) in values {
                catalog.validate_injection(id, Some(value), path)?;
            }
        }
    }
    Ok(())
}

fn validate_isolate(
    entry: &EntryOptions,
    catalog: &ExtensionCatalog,
    path: &str,
) -> Result<(), LoaderError> {
    let Some(isolate) = &entry.isolate else {
        return Ok(());
    };
    for (id, value) in isolate {
        match value {
            IsolateValue::Flag(true) => {}
            IsolateValue::Flag(false) => {
                return Err(LoaderError::InvalidEntry {
                    path: path.into(),
                    message: format!("isolate.{id} 仅允许 true 或非空字符串，不能为 false"),
                });
            }
            IsolateValue::Name(name) if name.is_empty() => {
                return Err(LoaderError::InvalidEntry {
                    path: path.into(),
                    message: format!("isolate.{id} 的命名标签不得为空"),
                });
            }
            IsolateValue::Name(_) => {}
        }
        catalog.validate_isolation(id, path)?;
    }
    Ok(())
}

fn ensure_version(version: u32) -> Result<(), LoaderError> {
    if version == CONFIG_VERSION {
        Ok(())
    } else {
        Err(LoaderError::UnsupportedVersion { found: version })
    }
}
