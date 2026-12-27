//! 启动、读取和编辑共享分层快照。发布前检查文件版本，失败恢复只覆盖本次写入。

use crate::{
    ConfigEditorConfig, EditLayer,
    patch_file::{PatchFileDocument, file_task, read_source},
    user_patch::{
        UserPatchDocument, UserPatchEdit, UserPatchStore, encode_document, parse_user, write_source,
    },
};
use cordis_loader::{
    EntryOptions, EntryPatch, ExtensionsConfig, LoaderControlError, SourceError, SourceErrorKind,
};
use cordis_plugin_include::{IncludeConfig, include_root_entry};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

/// 读取 deploy → user → home，生成包含完整 patches 的根 Include 声明。
///
/// Host 在 `loader.create()` 前调用；业务生命周期仅由 Include 初次加载执行。
/// 根 Entry ID 来自 `config.include_root`，必须是单段 ID，不是嵌套路径。
/// 不执行 Factory 校验或生命周期；文件内容、Factory 与来源树预检仍由 Loader/Include 负责。
pub async fn prepare_root_include(
    path: impl AsRef<Path>,
    config: &ConfigEditorConfig,
) -> Result<EntryOptions, LoaderControlError> {
    if config.include_root.is_empty() || config.include_root.contains(':') {
        return Err(layer_error("根 Include ID 必须是非空单段 ID".into()));
    }
    let path = path.as_ref().to_owned();
    let id = config.include_root.clone();
    // include_root_entry 的路径规范化也属于文件工作，不能在异步调度线程执行。
    let mut entry = file_task(move || Ok(include_root_entry(id, path)))
        .await
        .map_err(layer_error)?
        .map_err(|source| LoaderControlError::Source { source })?;
    let edit = UserPatchStore::new(&config.user_patch_path)
        .lock_sources(Some(config.home_patch_path.clone()))
        .await
        .map_err(layer_error)?;
    let snapshot =
        LayerSnapshot::capture(&edit, &config.deploy_patch_paths, &config.home_patch_path).await?;
    let mut include: IncludeConfig = entry
        .config
        .try_into()
        .map_err(|_| layer_error("无法解析生成的根 Include 配置".into()))?;
    entry.patch_sources = snapshot.sources(None);
    include.patches = snapshot.patches();
    entry.config = toml::Value::try_from(include)
        .map_err(|_| layer_error("无法序列化根 Include 配置".into()))?;
    Ok(entry)
}

/// 原文仅用于提交前比较，不能输出到诊断中。
struct SourceVersion {
    count: usize,
    path: PathBuf,
    text: Option<String>,
}

/// 同一编辑事务的原始输入。候选配置只替换选中的覆盖层，其他层与版本共享。
pub(crate) struct LayerSnapshot {
    pub(super) deploy: Arc<[EntryPatch]>,
    pub(super) home: Arc<[EntryPatch]>,
    pub user: UserPatchDocument,
    versions: Arc<[SourceVersion]>,
    user_path: PathBuf,
    home_source: Arc<SourceVersion>,
    original_user: Arc<Option<String>>,
    pub(super) home_text: Option<Arc<str>>,
}

impl LayerSnapshot {
    pub async fn capture(
        edit: &UserPatchEdit,
        deploy: &[PathBuf],
        home: &Path,
    ) -> Result<Self, LoaderControlError> {
        let paths = deploy.to_vec();
        let home = home.to_owned();
        edit.transaction(move |user_path| {
            let mut versions = Vec::new();
            let mut read = |path: PathBuf| {
                let text = read_source(&path)?;
                let document = PatchFileDocument::parse(&path, &text)?;
                versions.push(SourceVersion {
                    count: document.patches.len(),
                    path,
                    text,
                });
                Ok::<_, String>(document.patches)
            };
            let mut deploy = Vec::new();
            for path in paths {
                deploy.extend(read(path)?);
            }
            let home_text = read_source(&home)?;
            let home_source = Arc::new(SourceVersion {
                count: 0,
                path: home,
                text: home_text,
            });
            let home = PatchFileDocument::parse(&home_source.path, &home_source.text)?.patches;
            let text = read_source(&user_path)?;
            let user = parse_user(&user_path, &text)?;

            Ok(Self {
                deploy: deploy.into(),
                home: home.into(),
                user,
                user_path,
                versions: versions.into(),
                home_source,
                original_user: Arc::new(text),
                home_text: None,
            })
        })
        .await
        .map_err(layer_error)
    }

    pub fn with_user(&self, user: UserPatchDocument) -> Self {
        Self {
            deploy: self.deploy.clone(),
            home: self.home.clone(),
            user_path: self.user_path.clone(),
            versions: self.versions.clone(),
            home_source: self.home_source.clone(),
            original_user: self.original_user.clone(),
            home_text: None,
            user,
        }
    }

    fn ordered(&self, user: Vec<EntryPatch>) -> Vec<EntryPatch> {
        self.deploy
            .iter()
            .cloned()
            .chain(user)
            .chain(self.home.iter().cloned())
            .collect()
    }

    pub(super) fn sources(
        &self,
        published: Option<&PublishedPatch>,
    ) -> cordis_loader::PatchSources {
        let mut sources = cordis_loader::PatchSources::default();
        let mut add = |path: &Path, text: Option<&str>, count| {
            let text = match published {
                Some(file) if file.path == path => file.text.as_deref(),
                _ => text,
            };
            if count != 0 {
                let bytes = text.expect("parsed patches require a document").as_bytes();
                sources.push(
                    count,
                    path.display().to_string(),
                    cordis_loader::SourceRevision::new(bytes)
                        .with_positions(cordis_plugin_include::toml_position),
                );
            }
        };
        for file in self.versions.iter() {
            add(&file.path, file.text.as_deref(), file.count);
        }
        add(
            &self.user_path,
            self.original_user.as_ref().as_deref(),
            self.user.patches.len(),
        );
        add(
            &self.home_source.path,
            self.home_source.text.as_deref(),
            self.home.len(),
        );
        sources
    }

    pub fn patches(&self) -> Vec<EntryPatch> {
        self.ordered(self.user.to_entry_patches())
    }

    pub fn compose(&self) -> Result<cordis_loader::PatchResult, LoaderControlError> {
        ExtensionsConfig::compose_patches(&self.patches())
            .map_err(|source| LoaderControlError::Source { source })
    }

    pub fn inherited_tree(
        &self,
        target: EditLayer,
    ) -> Result<ExtensionsConfig, LoaderControlError> {
        let below = match target {
            EditLayer::User => self.deploy.to_vec(),
            EditLayer::Home => self
                .deploy
                .iter()
                .cloned()
                .chain(self.user.to_entry_patches())
                .collect(),
        };
        ExtensionsConfig::from_patches(&below)
            .map_err(|source| LoaderControlError::Source { source })
    }

    pub fn effective_tree(&self) -> Result<ExtensionsConfig, LoaderControlError> {
        Ok(self.compose()?.config)
    }

    pub(super) fn original_home(&self) -> Result<&str, LoaderControlError> {
        self.home_source
            .text
            .as_deref()
            .ok_or_else(|| layer_error("缺少 Home 覆盖原文".into()))
    }

    /// 在两层编辑锁内核对全部来源，发布时只修改选中的文件。
    pub async fn publish(
        &self,
        edit: &UserPatchEdit,
    ) -> Result<PublishedPatch, LoaderControlError> {
        let versions = self.versions.clone();
        let home = self.home_source.clone();
        let user = self.user.clone();
        let original_user = self.original_user.clone();
        let home_text = self.home_text.clone();
        let result = edit
            .transaction(move |user_path| {
                let (path, original, text) = match home_text {
                    Some(text) => (home.path.clone(), home.text.clone(), Some(text.to_string())),
                    None => (
                        user_path.clone(),
                        original_user.as_ref().clone(),
                        encode_document(&user)?,
                    ),
                };
                for version in versions.iter().chain([home.as_ref()]) {
                    if read_source(&version.path)? != version.text {
                        return Ok(Err(version.path.clone()));
                    }
                }
                if read_source(&user_path)? != *original_user {
                    return Ok(Err(user_path));
                }
                write_source(&path, text.as_deref())?;
                Ok(Ok(PublishedPatch {
                    path,
                    original,
                    text,
                }))
            })
            .await
            .map_err(layer_error)?;
        result.map_err(|path| LoaderControlError::ConfigConflict {
            source_id: path.display().to_string(),
        })
    }
}

pub(crate) struct PublishedPatch {
    path: PathBuf,
    original: Option<String>,
    text: Option<String>,
}

impl PublishedPatch {
    pub async fn restore(self, edit: &UserPatchEdit) -> Result<(), String> {
        edit.transaction(move |_| {
            if read_source(&self.path)? != self.text {
                return Err(format!("提交后文件已被外部修改：{}", self.path.display()));
            }
            write_source(&self.path, self.original.as_deref())
        })
        .await
    }
}

pub(crate) fn layer_error(message: String) -> LoaderControlError {
    LoaderControlError::Source {
        source: SourceError::new(SourceErrorKind::InvalidData, message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PATCH_FILE_VERSION, PatchFileDocument};
    use cordis_loader::apply_patches;

    #[tokio::test]
    async fn publication_rejects_each_changed_source_without_overwriting_user() {
        for layer in ["deploy", "home", "user"] {
            let dir = tempfile::tempdir().unwrap();
            let deploy = dir.path().join("deploy");
            let home = dir.path().join("home");
            let user = dir.path().join("user");
            std::fs::write(&deploy, "version = 1").unwrap();
            let edit = UserPatchStore::new(&user).begin_edit().await.unwrap();
            let snapshot = LayerSnapshot::capture(&edit, &[deploy], &home)
                .await
                .unwrap();
            let changed = dir.path().join(layer);
            std::fs::write(&changed, "external-secret = [").unwrap();
            let result = snapshot.publish(&edit).await;
            assert!(
                matches!(result, Err(LoaderControlError::ConfigConflict { source_id }) if source_id == changed.display().to_string())
            );
            assert_eq!(
                std::fs::read_to_string(changed).unwrap(),
                "external-secret = ["
            );
            assert_eq!(user.exists(), layer == "user");
        }
    }

    #[tokio::test]
    async fn restore_preserves_exact_document_and_rejects_intervening_writes() {
        let dir = tempfile::tempdir().unwrap();
        let user = dir.path().join("user");
        let original = "# formatting matters\nversion=1\n";
        std::fs::write(&user, original).unwrap();
        let edit = UserPatchStore::new(&user).begin_edit().await.unwrap();
        let snapshot = LayerSnapshot::capture(&edit, &[], &dir.path().join("home"))
            .await
            .unwrap();
        let mut document = snapshot.user.clone();
        document.upsert_disabled("one", "demo", Some(true));
        let candidate = snapshot.with_user(document);
        let published = candidate.publish(&edit).await.unwrap();
        published.restore(&edit).await.unwrap();
        assert_eq!(std::fs::read_to_string(&user).unwrap(), original);
        let published = candidate.publish(&edit).await.unwrap();
        std::fs::write(&user, "# external").unwrap();
        assert!(published.restore(&edit).await.is_err());
        assert_eq!(std::fs::read_to_string(&user).unwrap(), "# external");
    }

    #[tokio::test]
    async fn captured_layers_do_not_reread_files_when_composing_views() {
        let dir = tempfile::tempdir().unwrap();
        let deploy = dir.path().join("deploy.toml");
        let home = dir.path().join("home.toml");
        let document = PatchFileDocument {
            version: PATCH_FILE_VERSION,
            patches: vec![EntryPatch {
                insert: Some(vec![
                    EntryOptions::new("one", "public")
                        .with_config(toml::toml! { message = "old" }.into()),
                ]),
                ..Default::default()
            }],
        };
        std::fs::write(&deploy, toml::to_string(&document).unwrap()).unwrap();
        let edit = UserPatchStore::new(dir.path().join("user.toml"))
            .begin_edit()
            .await
            .unwrap();
        let captured = LayerSnapshot::capture(&edit, std::slice::from_ref(&deploy), &home)
            .await
            .unwrap();
        let expected = captured.patches();
        // 检查与投影之间即便文件被外部改写，也只能使用已经捕获的那份数据。
        std::fs::write(&deploy, "broken = [").unwrap();
        std::fs::write(&home, "broken = [").unwrap();
        assert!(captured.patches() == expected);
        let tree = captured.effective_tree().unwrap();
        assert_eq!(tree.extensions[0].name, "public");
        assert_eq!(tree.extensions[0].config["message"].as_str(), Some("old"));
    }

    #[tokio::test]
    async fn preparation_composes_layers_in_order_without_creating_the_root_file() {
        let dir = tempfile::tempdir().unwrap();
        let deploy_path = dir.path().join("deploy.toml");
        let user_path = dir.path().join("user.toml");
        let home_path = dir.path().join("home.toml");
        let root_path = dir.path().join("cordis.toml");
        let deploy = PatchFileDocument {
            version: PATCH_FILE_VERSION,
            patches: vec![EntryPatch {
                insert: Some(vec![
                    EntryOptions::new("demo", "demo").with_config(toml::toml! { value = 1 }.into()),
                ]),
                ..Default::default()
            }],
        };
        std::fs::write(&deploy_path, toml::to_string(&deploy).unwrap()).unwrap();
        let mut user = UserPatchDocument::empty();
        user.upsert_config("demo", "demo", Some(toml::toml! { value = 2 }.into()));
        UserPatchStore::new(&user_path).store(&user).await.unwrap();
        let home = PatchFileDocument {
            version: PATCH_FILE_VERSION,
            patches: vec![EntryPatch {
                id: Some("demo".into()),
                config: Some(toml::toml! { value = 3 }.into()),
                ..Default::default()
            }],
        };
        std::fs::write(&home_path, toml::to_string(&home).unwrap()).unwrap();
        let user_before = std::fs::read(&user_path).unwrap();
        let mut config = ConfigEditorConfig::new(vec![deploy_path.clone()], &user_path, &home_path);
        config.include_root = "project".into();
        let entry = prepare_root_include(&root_path, &config).await.unwrap();
        assert_eq!(entry.id, "project");
        for (i, file) in [&deploy_path, &user_path, &home_path].iter().enumerate() {
            let suffix = if i == 0 {
                "insert/0/config/value"
            } else {
                "config/value"
            };
            let loc = entry
                .patch_sources
                .locate(&format!("/patches/{i}/{suffix}"))
                .unwrap();
            assert_eq!(loc.source, file.display().to_string());
            assert_eq!(loc.pointer, format!("/patches/0/{suffix}"));
            assert!(loc.position.is_some());
        }
        let include: IncludeConfig = entry.config.try_into().unwrap();
        assert!(include.path.is_absolute());
        assert_eq!(include.patches.len(), 3);
        let tree = apply_patches(
            &ExtensionsConfig {
                version: 3,
                extensions: vec![],
            },
            &include.patches,
        )
        .unwrap();
        assert_eq!(tree.extensions[0].config["value"].as_integer(), Some(3));
        assert!(!root_path.exists());
        assert_eq!(std::fs::read(&user_path).unwrap(), user_before);
        assert_eq!(
            std::fs::read_to_string(&deploy_path).unwrap(),
            toml::to_string(&deploy).unwrap()
        );
    }

    #[tokio::test]
    async fn preparation_rejects_nested_root_ids_and_invalid_layer_documents() {
        let dir = tempfile::tempdir().unwrap();
        let deploy_path = dir.path().join("deploy.toml");
        std::fs::write(&deploy_path, "invalid = [").unwrap();
        let mut config = ConfigEditorConfig::new(
            vec![deploy_path],
            dir.path().join("user.toml"),
            dir.path().join("home.toml"),
        );
        let root_path = dir.path().join("cordis.toml");
        assert!(prepare_root_include(&root_path, &config).await.is_err());
        config.include_root = "parent:include".into();
        let error = prepare_root_include(&root_path, &config)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("单段 ID"));
        assert!(!root_path.exists());
        assert!(!config.user_patch_path.exists());
    }
}
