//! 可选条目树来源契约。文件、网络或其他存储由提供方实现，Loader 不解析来源。
use crate::ExtensionsConfig;
use cordis_core::Context;
use std::fmt;

/// 来源自己的版本载荷。仅在受信任的 Loader 与来源之间往返，不能发送给客户端。
#[derive(Clone)]
pub struct SourceRevision(
    std::sync::Arc<[u8]>,
    Option<std::sync::Arc<crate::PatchIndex>>,
    Option<PositionResolver>,
);

// 位置是解析元数据，版本比较只看来源载荷。
impl PartialEq for SourceRevision {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}
impl Eq for SourceRevision {}

/// 行、列均从 1 开始，列按 Unicode 字符计数。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourcePosition {
    pub line: usize,
    pub column: usize,
}

/// 从当前版本的原始字节和 JSON Pointer 查找值的位置，不允许读盘。
pub type PositionResolver = fn(&[u8], &str) -> Option<SourcePosition>;

/// 已加载声明的来源文件与文件内 JSON Pointer，不包含配置值。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldLocation {
    pub source: String,
    pub pointer: String,
    pub position: Option<SourcePosition>,
}
impl fmt::Display for FieldLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}#{}", self.source, self.pointer)?;
        if let Some(position) = self.position {
            write!(f, "（第 {} 行，第 {} 列）", position.line, position.column)?;
        }
        Ok(())
    }
}

impl SourceRevision {
    pub fn new(value: impl Into<Vec<u8>>) -> Self {
        Self(value.into().into(), None, None)
    }
    /// 索引必须来自解析本版本时的同一次补丁组合。
    pub fn with_index(mut self, index: crate::PatchIndex) -> Self {
        self.1 = Some(index.into());
        self
    }
    pub fn with_positions(mut self, resolve: PositionResolver) -> Self {
        self.2 = Some(resolve);
        self
    }
    pub(crate) fn position(&self, pointer: &str) -> Option<SourcePosition> {
        self.2?(&self.0, pointer)
    }
    pub(crate) fn index(&self) -> Option<&crate::PatchIndex> {
        self.1.as_deref()
    }
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}
impl fmt::Debug for SourceRevision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SourceRevision(..)")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceErrorKind {
    Io,
    InvalidData,
    Conflict,
    ReadOnly,
    Unavailable,
}

/// message 只能包含来源位置与错误分类，不得包含文件正文、解析输入或凭据。
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct SourceError {
    pub kind: SourceErrorKind,
    pub message: String,
}
impl SourceError {
    pub fn new(kind: SourceErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

pub struct SourceDocument {
    pub config: ExtensionsConfig,
    pub revision: SourceRevision,
}

/// 所有方法在所属树的提交串行边界内调用；write 必须再次检查 expected。
/// validate_write 必须拒绝无法往返到目标声明的写入，且不得产生持久化副作用。
/// identity/context 只访问内存；来源实现必须隔离阻塞 I/O，不得阻塞异步调度线程。
#[async_trait::async_trait]
pub trait EntryTreeSource: Send + Sync + 'static {
    fn identity(&self) -> String;
    /// 纯内存的所属树生命周期信息日志策略；错误诊断不受该开关影响。
    fn enable_logs(&self) -> bool;
    /// 建立来源元数据；定义原地更新成功后也会调用，以提交提供方的共享上下文策略。
    fn context(&self, owner: &Context) -> Result<Context, SourceError>;
    async fn read(&self) -> Result<SourceDocument, SourceError>;
    async fn check_revision(&self, expected: &SourceRevision) -> Result<(), SourceError>;
    async fn validate_write(&self, config: &ExtensionsConfig) -> Result<(), SourceError>;
    async fn write(
        &self,
        config: &ExtensionsConfig,
        expected: &SourceRevision,
    ) -> Result<SourceRevision, SourceError>;
}

/// 按拼接顺序保存外部 patch 文档，文件内数组下标从零重新计数。
#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct PatchSources(std::sync::Arc<Vec<(usize, String, SourceRevision)>>);

impl PatchSources {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn push(&mut self, count: usize, source: String, revision: SourceRevision) {
        if count != 0 {
            std::sync::Arc::make_mut(&mut self.0).push((count, source, revision));
        }
    }

    pub fn locate(&self, pointer: &str) -> Option<FieldLocation> {
        let (number, tail) = pointer.strip_prefix("/patches/")?.split_once('/')?;
        let mut index = number.parse::<usize>().ok()?;
        for (count, source, revision) in self.0.iter() {
            if index < *count {
                let pointer = format!("/patches/{index}/{tail}");
                return Some(FieldLocation {
                    source: source.clone(),
                    position: revision.position(&pointer),
                    pointer,
                });
            }
            index -= count;
        }
        None
    }
}
