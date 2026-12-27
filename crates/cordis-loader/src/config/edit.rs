use super::{EntryOptions, ExtensionsConfig, InjectConfig, IsolateConfig};
use crate::{LoaderControlError, LoaderError};

#[derive(Debug, Clone, Default)]
pub struct EntryUpdate {
    pub config: Option<toml::Value>,
    pub disabled: Option<bool>,
    pub inject: Option<Option<InjectConfig>>,
    pub isolate: Option<Option<IsolateConfig>>,
}

impl EntryUpdate {
    pub(super) fn apply_to(self, entry: &mut EntryOptions) {
        if let Some(config) = self.config {
            entry.patch_sources = Default::default();
            entry.config = config;
        }
        if let Some(disabled) = self.disabled {
            entry.disabled = disabled;
        }
        if let Some(inject) = self.inject {
            entry.inject = inject;
        }
        if let Some(isolate) = self.isolate {
            entry.isolate = isolate;
        }
    }
}

impl ExtensionsConfig {
    /// 按树内本地 ID 查询，Group 不形成独立命名空间。
    pub fn find_entry(&self, id: &str) -> Result<Option<EntryOptions>, LoaderError> {
        if id.is_empty() || id.contains(':') {
            return Err(LoaderError::InvalidEntry {
                path: id.into(),
                message: "id 不得为空或包含 ':'".into(),
            });
        }
        lookup(&self.extensions, id)
    }
}

fn lookup(entries: &[EntryOptions], id: &str) -> Result<Option<EntryOptions>, LoaderError> {
    for entry in entries {
        if entry.id == id {
            return Ok(Some(entry.clone()));
        }
        if entry.group
            && let Some(found) = lookup(&entry.children()?, id)?
        {
            return Ok(Some(found));
        }
    }
    Ok(None)
}
/// 在同一 EntryTree 的嵌套声明中按本地 ID 查找；Group 不是地址命名空间。
pub(crate) fn find_entry(
    entries: &[EntryOptions],
    id: &str,
) -> Result<EntryOptions, LoaderControlError> {
    if id.is_empty() || id.contains(':') {
        return Err(LoaderControlError::EntryNotFound { path: id.into() });
    }
    lookup(entries, id)?.ok_or_else(|| LoaderControlError::EntryNotFound { path: id.into() })
}

pub(crate) fn edit_entry(
    entries: &mut [EntryOptions],
    id: &str,
    edit: &mut impl FnMut(&mut EntryOptions) -> Result<(), LoaderError>,
) -> Result<bool, LoaderError> {
    for entry in entries {
        if entry.id == id {
            edit(entry)?;
            return Ok(true);
        }
        if entry.group {
            let mut children = entry.children()?;
            if edit_entry(&mut children, id, edit)? {
                entry.set_children(children)?;
                return Ok(true);
            }
        }
    }
    Ok(false)
}

pub(crate) fn insert_entry(
    entries: &mut Vec<EntryOptions>,
    parent: Option<&str>,
    position: Option<usize>,
    entry: EntryOptions,
) -> Result<(), LoaderControlError> {
    if lookup(entries, &entry.id)?.is_some() {
        return Err(LoaderControlError::EntryExists { path: entry.id });
    }
    if !insert_entries(entries, parent, position, vec![entry])? {
        return Err(LoaderControlError::ParentNotGroup {
            path: parent.expect("a root insert always has a target").into(),
        });
    }
    Ok(())
}

/// 同一个插入路径供运行时定位插入与声明式批量追加使用。
pub(super) fn insert_entries(
    entries: &mut Vec<EntryOptions>,
    parent: Option<&str>,
    position: Option<usize>,
    mut additions: Vec<EntryOptions>,
) -> Result<bool, LoaderError> {
    let mut insert = |target: &mut Vec<EntryOptions>| {
        let index = position.unwrap_or(target.len()).min(target.len());
        target.splice(index..index, additions.drain(..));
    };
    let Some(parent) = parent else {
        insert(entries);
        return Ok(true);
    };
    if parent.is_empty() || parent.contains(':') {
        return Ok(false);
    }
    let mut inserted = false;
    edit_entry(entries, parent, &mut |group| {
        if group.group {
            let mut children = group.children()?;
            insert(&mut children);
            group.set_children(children)?;
            inserted = true;
        }
        Ok(())
    })?;
    Ok(inserted)
}

pub(crate) fn remove_entry(
    entries: &mut Vec<EntryOptions>,
    id: &str,
) -> Result<EntryOptions, LoaderControlError> {
    if id.is_empty() || id.contains(':') {
        return Err(LoaderControlError::EntryNotFound { path: id.into() });
    }
    fn remove(
        entries: &mut Vec<EntryOptions>,
        id: &str,
    ) -> Result<Option<EntryOptions>, LoaderControlError> {
        if let Some(index) = entries.iter().position(|entry| entry.id == id) {
            return Ok(Some(entries.remove(index)));
        }
        for entry in entries {
            if entry.group {
                let mut children = entry.children()?;
                if let Some(found) = remove(&mut children, id)? {
                    entry.set_children(children)?;
                    return Ok(Some(found));
                }
            }
        }
        Ok(None)
    }
    remove(entries, id)?.ok_or_else(|| LoaderControlError::EntryNotFound { path: id.into() })
}

pub(crate) fn move_local(
    config: &mut ExtensionsConfig,
    path: &str,
    parent: Option<&str>,
    position: Option<usize>,
) -> Result<(), LoaderControlError> {
    let entry = find_entry(&config.extensions, path)?;
    if let Some(parent) = parent {
        let descendant = entry.group && lookup(&entry.children()?, parent)?.is_some();
        if parent == path || descendant {
            return Err(LoaderControlError::InvalidMove { path: path.into() });
        }
    }
    let entry = remove_entry(&mut config.extensions, path)?;
    insert_entry(&mut config.extensions, parent, position, entry)
}

pub(crate) fn patch_entry(
    entries: &mut [EntryOptions],
    path: &str,
    patch: EntryUpdate,
) -> Result<(), LoaderControlError> {
    if path.is_empty()
        || path.contains(':')
        || !edit_entry(entries, path, &mut |entry| {
            patch.clone().apply_to(entry);
            Ok(())
        })?
    {
        return Err(LoaderControlError::EntryNotFound { path: path.into() });
    }
    Ok(())
}
