# 配置控制面拆分

管理界面配置与插件库存由 Host 显式挂载插件承接；Loader 只提供受信任的 snapshot/commit 原语。无 Loader 兼容层或 deprecated 转发（对齐 DeepSeek）。

相关包：

- [`cordis-plugin-config-editor`](../crates/cordis-plugin-config-editor) — 多层 patch 组成与 reconcile；可选整表 `commit_source`
- [`cordis-plugin-settings`](../crates/cordis-plugin-settings) — Schema 表单投影与秘密安全编辑
- [`cordis-plugin-plugin-manager`](../crates/cordis-plugin-plugin-manager) — Entry 库存与启停门面

对照 DeepSeek：`@deepseek-ai/dsh-config-editor`、`@deepseek-ai/dsh-settings`、`@deepseek-ai/dsh-plugin-manager`（`listPlugins` / `setPluginEnabled`；不含 pnpm/安装）。  
行为细则见 [Host 配置控制面](host.md#面向管理界面的配置控制面)。

## 分层

```text
浏览器 / 管理 UI
        │  HTTP · 鉴权 · DTO（应用 Host）
        ├─► cordis-plugin-plugin-manager  ← list_plugins / set_plugin_enabled / watch
        │         │ 启停委托
        ▼         ▼
cordis-plugin-settings          ← list / describe / mutate / watch（raw base · inherited · value）
        │  按来源委托覆盖层提交
        ▼
cordis-plugin-config-editor     ← 唯一 include_root · managed_entries · raw 继承 · 写回
        │
        ├─► 各插件 deploy patch（只读于 UI）
        ├─► 本机 user patch（默认写入层）
        ├─► 本机 home patch（已有覆盖的写入层，优先于 user）
        ├─► cordis-loader       ← snapshot / update(include) / reconcile
        └─► cordis-plugin-include ← 空根 path；patches 为运行时全量载体
```

| 层 | 拥有 | 不拥有 |
| --- | --- | --- |
| **plugin-manager** | 根 Include 下 Entry 库存（投影 `managed_entries`）、`set_plugin_enabled`、`watch` | 表单字段、HTTP、pnpm、另存 `include_root` |
| **settings** | `list` / 安全投影 / Set/Unset（只用 raw 恢复）/ `watch` | 文件 I/O、启停、另存 `include_root`、读投影走 `prepare` |
| **config-editor** | **唯一** `include_root`、`managed_entries`、raw 继承、`editability`、按来源写回 | 表单投影、HTTP |
| **Loader / Catalog** | snapshot/commit；`project` 类型投影；`prepare` 仅变更预检 | 表单 DTO、产品 user 语义 |
| **Include** | 路径、编解码、文件事务；`patches` 为组成载体 | 管理界面语义、本机 user 权威 |
| **应用 Host** | HTTP、鉴权、页面；注入 deploy 路径列表与 user/home 绝对路径 | 不得把偏好文档冒充 Entry Config |

## 配置组合和提交

`cordis_loader::EntryPatch` 描述插入或整表覆盖。`ExtensionsConfig::from_patches` 从空根生成配置，`cordis_loader::apply_patches` 在给定配置的副本上执行同一算法。两者都逐条验证中间树。Loader 与 Include 共享结构校验，Catalog 另行检查工厂和服务声明。

Config Editor 在读取时捕获有序 deploy、user、home 文档。启动、reload 和表单视图使用同一层次顺序。编辑和启停只替换目标层，校验完成后再次比对来源原文及文件是否存在。发现变化返回 `ConfigConflict`，由调用方重新载入后发起新编辑。提交使用已验证快照生成的 patches。

协调失败时，只有目标文件仍等于本次发布内容才恢复原文（包括注释和原先缺失的状态）。恢复失败会同时报告协调错误与恢复错误。文件恢复不保证已执行的插件生命周期回滚。外部工具若绕过编辑锁，仍可在最后一次文件检查与写入之间修改文件。

### 字段来源和失败恢复

`ExtensionsConfig::compose_patches` 返回配置树和 `PatchIndex`。索引按树内 ID 记录声明与每个字段最后一次显式覆盖的位置。序号从零起算。替换 Group 子树会清除旧子树的来源，包括随后复用的 ID。

表单仅编辑 deploy 声明的普通业务条目。受信任的 Config Editor 可以直接启停 deploy 声明的嵌套 Include。`config` 与 `disabled` 独立路由，已有 home 覆盖的字段写回共享 home，其余写 user。表单的 `edit_layer` 标明 config 的写入层。写 user 时继承 deploy，写 home 时继承 deploy ∘ user。恢复到继承值会清掉当前层该字段的全部覆盖，其他字段继续生效。多个宿主共享同一 home 时，后续加载都会看到该修改。

写操作按路径顺序锁定 user 与 home。恢复文件后，编辑器核对当前 Include 声明，读取最新 revision，再提交此前的完整声明。恢复成功仍返回原提交错误；重新协调失败返回 `ConfigRecoveryFailed { original, recovery }`。若文件已被外部覆盖，停止恢复并报告两次失败。

## 空根 / deploy / user / home / effective

| 层 | 含义 | 持久化 |
| --- | --- | --- |
| **空根** | Include `path` 指向的空条目列表 | 如 `cordis.toml`（Host 代码挂载，对齐 DSH `cordis.yml`）；UI 不写 |
| **deploy** | 各插件有序 `cordis.patch.toml`（通常根 `insert`） | 包内文件；UI 不写 |
| **user** | 本机覆盖：Entry `config` 与启停 `disabled` | Host 注入（如 `user.patches.toml`） |
| **home** | 更高优先本机覆盖 | Host 注入（如 `home.patches.toml`），仅修改既有覆盖 |
| **base（raw）** | 写入层下方的原始 TOML | 不落盘；Unset 恢复源；输入 Schema 脱敏 |
| **inherited（投影）** | 对 raw base 的 Catalog 类型投影（含 Serde 默认）；仅输入无法独立解析时为 None | 执行故障明确报错；仅展示，不退回 raw 混用 |
| **config / effective** | deploy ∘ user ∘ home 的 raw 配置 | 不单独落盘；经 Include `patches` 同步 |
| **value / resolved** | Active 实例的类型解析快照；其他状态为 None | 仅展示 |

产品 **user ≠** Include 配置里的 `patches` 字段语义：后者是调和载体；权威在独立文档与各插件 deploy 文件。  
**user ≠** 应用偏好（例如工作台 `settings.toml` / `workbench-settings`）：那是第三命名空间。

表单 `mutate` / 启停：**按字段来源写入 user 或 home 文档**，再 reconcile；禁止 bake 空根或 deploy。`Unset` 只对 **raw base** 有键则 set、无键则删（不把 Serde 默认写入 user）。`edit` 按当前字段来源选择目标层。**能 `describe` ≠ 允许 `mutate`**。目录与能力经 `managed_entries` 同事务。产品启停经 `PLUGIN_MANAGER`。

Host 在代码中挂根 Include（空根 `cordis.toml`），不使用独立 bootstrap 配方文件，也不把空根拆进业务插件。

## 插件定义

各内置插件 crate 通过 `cordis_core::plugin_definition!(pub static PLUGIN_DEFINITION = "plugin.name";);` 导出共享定义（展开类型仍为 `LazyLock<PluginDefinition>`）。Host 挂载时显式传入对应定义；名称是可选展示信息，不作为相等或分组依据。Loader 另导出 `GROUP_DEFINITION`，供内存 Group 使用。

挂载顺序：Loader → `prepare_root_include(path, &config).await` 组合完整 patches →
`loader.create(entry, None, None).await` 初次挂载根 Include → `ConfigEditorPlugin::new(config)` →
`SettingsPlugin` → `PluginManagerPlugin`。启动组合函数与运行期编辑共用分层读取规则；
ConfigEditor 挂载仅注册服务，不读取或协调业务声明。初次业务 Failed 不会拖掉配置控制面，
后续编辑失败仍必须通过操作返回值报告。

## 非目标

- 不引入独立 Settings 持久化存储替代 Entry 声明。
- 不把 HTTP、鉴权或前端组件放进 cordis-rs。
- PluginManager 首版不做 bundle 安装、选层、pnpm 或 profile `package.json`。
- 首版不做 XDG / CLI `--patch` 更高优先级层。
- 不在 Loader 上保留 `describe_config` / `mutate_config` 兼容入口。
