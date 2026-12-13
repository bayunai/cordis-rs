//! Host 显式挂载的配置编辑器：deploy ∘ user ∘ home + Loader reconcile。
//!
//! 表单按字段来源写回 user 或 home，不 bake 空根或各插件 deploy patch。
//! 投影见 [`cordis_plugin_settings`]。

mod composition;
mod layers;
mod patch_file;
mod service;
mod target;
mod user_patch;

pub use composition::prepare_root_include;
pub use layers::{
    ConfigEditability, ConfigEditorConfig, ConfigReadOnlyReason, LayeredEntryConfig, ManagedEntry,
};
pub use patch_file::{PATCH_FILE_VERSION, PatchFileDocument, load_ordered_patches};
pub use service::{CONFIG_EDITOR, ConfigEditorPlugin, ConfigEditorService};
pub use target::EditLayer;
pub use user_patch::{
    USER_PATCH_VERSION, UserPatch, UserPatchDocument, UserPatchEdit, UserPatchStore,
};

pub use cordis_loader::{ConfigRevision, EntryConfigSnapshot, LoaderControlError};

cordis_core::plugin_definition!(
    /// 此插件的共享定义；展示名称不参与身份比较。
    pub static PLUGIN_DEFINITION = "cordis.config-editor";
);
