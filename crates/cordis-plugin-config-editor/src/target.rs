//! 只允许编辑由 deploy 声明的条目。config 与 disabled 分别选择覆盖层。
use crate::{
    PatchFileDocument,
    composition::{LayerSnapshot, layer_error},
};
use cordis_loader::{EntryField, LoaderControlError, PatchIndex, PatchOrigin};
use serde::Serialize;
use toml_edit::{DocumentMut, Item};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EditLayer {
    User,
    Home,
}

pub(super) enum Change {
    Config(Option<toml::Value>),
    Disabled(Option<bool>),
}

pub(super) fn declared_by_deploy(index: &PatchIndex, id: &str, deploy_len: usize) -> bool {
    matches!(index.declaration(id), Some(PatchOrigin::Insert(row) | PatchOrigin::Override(row)) if row < deploy_len)
}

impl LayerSnapshot {
    pub(super) fn target(
        &self,
        index: &PatchIndex,
        id: &str,
        field: EntryField,
    ) -> Option<EditLayer> {
        if !declared_by_deploy(index, id, self.deploy.len()) {
            return None;
        }
        let start = self.deploy.len() + self.user.patches.len();
        Some(match index.field(id, field) {
            Some(PatchOrigin::Override(row)) if row >= start => EditLayer::Home,
            _ => EditLayer::User,
        })
    }

    pub(super) fn change(
        &self,
        layer: EditLayer,
        id: &str,
        factory: &str,
        change: Change,
    ) -> Result<Self, LoaderControlError> {
        let mut user = self.user.clone();
        if layer == EditLayer::User {
            match change {
                Change::Config(value) => user.upsert_config(id, factory, value),
                Change::Disabled(value) => user.upsert_disabled(id, factory, value),
            }
            return Ok(self.with_user(user));
        }
        let (key, value) = match change {
            Change::Config(value) => ("config", value),
            Change::Disabled(value) => ("disabled", value.map(toml::Value::Boolean)),
        };
        let text = self.original_home()?;
        let mut document = text
            .parse::<DocumentMut>()
            .map_err(|_| layer_error("Home 文档结构无效".into()))?;
        let rows = document
            .get_mut("patches")
            .ok_or(LoaderControlError::ConfigNotEditable)?;
        // 设值只更新最后一个覆盖。恢复继承时移除所有同字段覆盖，保留其他字段与插入项。
        for (i, patch) in self.home.iter().enumerate().rev() {
            if patch.id.as_deref() != Some(id)
                || patch.insert.is_some()
                || patch.name.as_deref().is_some_and(|name| name != factory)
            {
                continue;
            }
            let row = rows
                .get_mut(i)
                .and_then(Item::as_table_like_mut)
                .ok_or_else(|| layer_error("Home patch 行结构无效".into()))?;
            if !row.contains_key(key) {
                continue;
            }
            if let Some(value) = &value {
                let encoded = value
                    .serialize(toml_edit::ser::ValueSerializer::new())
                    .map_err(|_| layer_error("无法编码 Home 覆盖".into()))?;
                row.insert(key, Item::Value(encoded));
                break;
            }
            row.remove(key);
            if row.iter().all(|(key, _)| matches!(key, "id" | "name")) {
                if let Some(array) = rows.as_array_of_tables_mut() {
                    array.remove(i);
                } else if let Some(array) = rows.as_array_mut() {
                    array.remove(i);
                } else {
                    return Err(layer_error("Home patches 必须为数组".into()));
                }
            }
        }
        let text = document.to_string();
        let mut next = self.with_user(user);
        let parsed = PatchFileDocument::parse(std::path::Path::new("home"), &Some(text.clone()))
            .map_err(layer_error)?;
        next.home = parsed.patches.into();
        next.home_text = Some(text.into());
        Ok(next)
    }
}
