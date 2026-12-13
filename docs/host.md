# `cordis-loader`：静态 EntryTree Host

`cordis-host` 只创建和关闭 Runtime。`cordis-loader` 的 `LoaderPlugin` 是应用显式挂载的
普通插件：它从静态 Catalog 构造业务插件，并把配置声明收敛为一棵可管理的 EntryTree。
Loader 根树只在内存中；根文件和嵌套文件均由显式登记的 Include 来源树承载。

```rust
let host = CordisHost::new()?;
let mut catalog = build_catalog()?;
catalog.register(&cordis_plugin_include::PLUGIN_DEFINITION, cordis_plugin_include::IncludeFactory)?;
let plugin = LoaderPlugin::new(catalog);
let _loader_fiber = host.root().plugin(&cordis_loader::PLUGIN_DEFINITION, Arc::new(plugin)).await?;
let loader = host.root().get(LOADER)?;
loader.create(cordis_plugin_include::include_root_entry("include", "cordis.toml")?, None, None).await?;
```

保留 `_loader_fiber` 直到应用关闭；释放它会撤销 `LOADER` 并后序释放整棵条目树。
Loader 挂载后即为空树 Active；启动条目与运行期条目统一使用 `create()`。配置预检或业务
挂载失败由该调用返回，不升级为 Loader 自身挂载失败。内存根保留已通过预检但业务挂载失败的
声明供修复；来源树仍沿用生命周期失败不写回的规则。应用入口自行决定遇到必需条目失败时
退出，或明确报告错误并继续提供管理界面，不得把 Failed/Pending 快照表述为全部启动成功。

## 配置树

Host 直挂根 v3 文档（约定名 `cordis.toml`）。不分层时用 `include_root_entry`；
产品分层启动先调用 `prepare_root_include(path, &config).await`，将 deploy ∘ user ∘ home
作为完整 Include `patches` 交给 `loader.create()`。ConfigEditor 本身不负责初次挂载；
测试与示例也可把条目直接写进该文件。文档结构：

```toml
# cordis.toml
version = 3

[[extensions]]
id = "infrastructure"
name = "cordis:group"
group = true

[extensions.isolate]
database = true

[[extensions.config]]
id = "database"
name = "postgres.connector"

[extensions.config.config]
url_env = "DATABASE_URL"

[[extensions.config]]
id = "reports"
name = "cordis:group"
group = true

[[extensions.config.config]]
id = "exporter"
name = "report.exporter"
disabled = true
```

普通条目使用 `id`、`name`、`config`、`disabled` 与可选 `inject` / `isolate`。Group 必须使用保留
`name = "cordis:group"` 和 `group = true`，其 `config` 是子条目数组。Group 组织父子关系，但不增加地址前缀：以上示例的 Group 地址为 `include:infrastructure`、`include:reports`，数据库与导出器地址分别为 `include:database`、`include:exporter`。

每个 ID 必须非空且不能包含 `:`；同一树内的所有条目共用一个 ID 空间，跨 Group 的重名也会在预检时拒绝。地址由所属 Include 树的前缀加树内 ID 构成；只有跨 Include 边界才增加一个 `:` 段。不同来源树可使用相同局部 ID，例如 `include:worker` 与 `include:reports:worker`。不会解析旧 Group 前缀地址或建立别名。

**Group vs Include：**

| | Group | Include（`cordis-plugin-include`） |
| --- | --- | --- |
| 子项存放 | 内联在父条目 `config` 数组 | 独立 v3 TOML／JSON／YAML 文档 |
| 注册 | Loader 内建 | Catalog 显式 `register(&definition, IncludeFactory)` |
| 地址 | 不增加前缀；成员 ID 在所属树内唯一 | 子树地址增加 Include 载体前缀 |
| 持久化 | 由所属树来源决定；内存树不落盘 | 只写回 Include 自己的文件 |
| 重载 | 重载所属来源树 | `loader.subtree("include:reports")?.reload()` |

旧平面 v1 与 v2 不再被读取；需将配置显式迁移到 v3。

## Factory、inject 与 isolate

`name` 只匹配应用在 `host/catalog.rs` 编译期注册的 `ExtensionFactory`，不会加载动态库或第三方模块。
`Loader::factories()` 返回业务 Factory 的 JSON Schema。

所有包统一使用 `register()`，Factory 的 `prepare()` 返回普通或热配置预备结果。
Include 使用专用的 `PreparedExtension::tree()` 来源树载体结果，不修改 Core 生命周期接口。
完整输入 Schema 供管理界面使用；`ConfigRef`、revision 和写入端不进入 TOML 或 Schema。
普通插件不声明空热配置；只有 `PreparedExtension::volatile()` 创建热绑定。
根树和 Include 子树的普通配置更新／reload 都经过相同的预检与局部 reconcile；移动的两侧提交规则见下文管理 API。
仅普通配置相同、热配置变化且原 Fiber 仍 Active、上下文未变化时，才原地提交；
所有生命周期操作成功后再提交热值，提交前再次核对 Fiber 身份与绑定。
普通配置更新／reload 的生命周期失败不提交目标配置与文件 revision；已经发生的生命周期操作或热提交不回滚。
这些操作的写回失败使用 `Persist`，明确报告已生效、未保存。

热配置 revision 从零开始，仅实际值变化递增。替换、禁用恢复、完整移动重挂或 Group 重建为新实例
创建新引用；同树换 Group 保持条目地址，但不保证 Fiber ID 或热引用保持不变；无关条目不受影响。`await_idle()` 仅等待 Loader 完成提交，不等待订阅者。
不自动监听文件；将来监听/HMR 插件可复用显式 reload 路径。

本次 Factory API 直接收敛为 `prepare()` 与 `PreparedExtension`；工作区内调用方已迁移，
外部应用须同步修改 Factory 实现与登记入口。TOML 格式不变，不提供旧接口兼容层。

除 Factory 外，宿主可注册可配置注入项与可隔离服务：

```rust
catalog.register_injection(InjectionDescriptor::intercepted(
    "database", DATABASE, DATABASE_OPTIONS,
))?;
catalog.register_isolation(IsolationDescriptor::new("database", DATABASE))?;
catalog.register_isolation(IsolationDescriptor::new("logger", LOGGER))?;
```

条目中 `inject = ["database"]` 仅声明必需服务；映射形式在声明依赖的同时为该条目 Context
写入强类型 `ConfigKey` 覆盖：

```toml
[extensions.inject]
database = { read_only = true }
```

未知服务、不可配置服务的映射值或不符合 Schema 的配置都会在 reconcile 前失败。

`inject = { ... }` **只覆盖 ConfigKey，不会隔离服务**：映射写入的 `intercept` 与所属
服务域共享同一 Service identity；同域内兄弟条目仍可互相 `get` 到对方的 `provide`。

Group 上的 `inject = { ... }` 会下传给整棵子树：子条目（及嵌套 Group）沿父链读取
Config 时可见该覆盖；嵌套 Group 再写同名 ConfigKey 时，子覆盖优先。

服务隔离只用 `isolate`（须先在 Catalog 登记 `IsolationDescriptor`）：

```toml
[extensions.isolate]
logger = true            # 本路径独占运行期标签
database = "team-ab"     # Loader 内按「ServiceId + 标签名」复用
```

- `true`：该路径对该服务独占隔离槽。
- 非空字符串：同 `(ServiceId, 标签名)` 跨条目/跨 Group 共享同一 `IsolationLabel`。
- `false`、空串、未登记服务名 → 预检失败，零生命周期变更。

挂载顺序：父 Context → 按条目 `isolate` 链式 overlay → 既有 `inject` intercept → 挂 Fiber。

## 服务域边界

Group **只**组织 EntryTree / 生命周期 / 父子 Context，**不再** `extend()` 造独立服务域。
未声明 `isolate` 的服务与父同槽：可共享，也可因重复 `provide` 得到 `ServiceConflict`。

| 位置 | 服务可见性 |
| --- | --- |
| 顶层普通 Entry | 默认共享 Loader 根服务域 |
| Group | 默认与父同域；仅声明的 `isolate` Key 被隔离 |
| 同域兄弟 | 互相可见对方的 `provide`；同 Key 重复 provide → `ServiceConflict` |
| 经 `isolate` 隔离的 Key | 仅同隔离槽内可见；跨槽互不可见 |

因此：

- 同级依赖（同顶层或同 Group、且未隔离该 Key）可以正常 `provide` → `inject` 激活。
- 需要跨 Group 隐藏或并存同一 `ServiceKey` 时，显式写 `isolate`。
- 两 Group 使用同一命名标签字符串时，跨组共享该服务槽；同标签重复 Provider 冲突。
- 同名标签绑定不同服务键时互不串槽。

普通 Entry **不是**默认服务边界；不要假设每个条目或每个 Group 有独立服务域。

## 管理 API 与可见性

`Loader` 提供 `entries()`、`factories()`、`injections()`、`isolations()`、`subtree()`、
`attach_subtree()`、`create()`、`update()`、`remove()`、`reload()` 和 `await_idle()`。
`attach_subtree()` 接收通用 `EntryTreeSource`，不接收文件路径。
`create` / `update` / `remove` 接受**完整路径**（如 `include:worker`），按路径定位所属来源树后改局部声明；
`parent` 为 Include 载体路径时表示插入或移动到该来源树顶层。调用方不必先 `subtree()`。
`subtree("include")` / `subtree("include:reports")` 仍可用于 `reload` 或局部路径 CRUD。
内存根没有来源可 reload。来源的读取、版本检查、写入预检及持久化均为异步操作；Loader 在所属树的操作锁内等待完成。
Include 将文件事务放入阻塞任务，文件 I/O 不占用 Tokio 异步工作线程。
`Loader::update` 的 `parent: Option<Option<&str>>` 明确区分：

| `parent` | 全局 `Loader::update` | `LoaderSubtree::update` |
| --- | --- | --- |
| `None` | 保持当前父级 | 保持当前父级 |
| `Some(None)` | 移到 Loader 内存根树顶层，可跨来源 | 移到当前子树顶层 |
| `Some(Some(parent))` | 目标 Group 完整地址，或 Include 载体地址所指树根 | 当前树内的目标 Group ID；不能跨 Include 边界 |

`update` 支持同树换 Group，也支持移动到其他 Include 的树根或 Group。`parent` 是目标 Group 的完整地址；目标为 Include 载体时表示该来源树顶层。同树换 Group 保持地址，因为 Group 不参与地址前缀；父上下文改变时按旧归属后序释放、目标归属前序挂载，Fiber ID 可以变化。仅调整同一父项下的排序不重挂载。

跨 Include 移动将条目及其 Group 内属于同一树的成员一并转入目标树，源树移除、目标树插入；移动后使用目标来源前缀。嵌套 Include 仍是独立来源树，不将其文件内容展开成目标树成员。不能移动到自身或自身后代，目标树任何 Group 内已存在相同 ID 时也拒绝。

移动在任何运行时变更前对两侧完整候选树、目标 ID、Factory、配置、服务声明、来源版本和写回能力进行预检。运行时协调提交后先写目标来源，目标写入成功后才写源来源；目标失败时不写源。任一阶段失败都不回滚已经发生的生命周期或文件变更，错误包含源、目标各自的运行时与持久化状态。两份文件不是一个原子事务，不能把失败解释为未执行；调用方须按返回的实际状态重新读取快照及文件，再显式处理。取消调用方等待不会取消已接受的移动协调。

移动的运行时或写回阶段失败返回 `LoaderControlError::Move`：

```rust
LoaderControlError::Move {
    snapshot: Box<LoaderSnapshot>,
    origin: MovePersistence,
    destination: MovePersistence,
    lifecycle_errors: Vec<LoaderError>,
}
```

`snapshot` 是实际运行状态，`lifecycle_errors` 列出生命周期阶段的失败；`origin` 和 `destination` 分别描述源、目标持久化：

| `MovePersistence` | 含义 |
| --- | --- |
| `NotRequired` | 该侧无需独立写回，例如 Loader 内存根或同树移动的源侧 |
| `Written { source_id }` | 已完成该来源写回 |
| `Failed { source_id, error: Box<SourceError> }` | 已尝试写回但失败，保留具体来源错误 |
| `NotAttempted { source_id }` | 因前序阶段失败而未尝试该来源写回 |

同树移动也使用 `Move` 报告运行时或持久化失败：`origin` 为 `NotRequired`，`destination` 描述所属来源的一次写回。预检阶段直接返回对应配置或来源错误，尚未进入移动提交。不要只检查快照中的路径判断文件是否已经保存。

Loader reconcile 是**局部**的：仅创建、删除、移动、启停或配置/`inject`/`isolate` 变化的 Entry/子树
参与生命周期；无关 Entry 保留原 Fiber ID、Context 与服务。普通 Entry 仅 `config` 变化且
`inject`/`isolate`/父 Context 不变时走 `Fiber::replace`。Group 的 `inject` 或 `isolate` 变化会
重建该 Group 整棵子树；仅 `disabled` 变化时保留 Group Fiber/Context，按祖先禁用规则启停后代。
纯排序只更新 `LoaderSnapshot.entries` 前序与持久化文件顺序，**不**重启任何 Fiber。依赖关系仍须
通过 `inject` 声明，排序不是业务依赖表达方式。成功 reconcile 后会清理目标树不再引用的命名隔离标签。
全局 `await_idle()` / 快照按根树前序聚合，并在 Include 路径后插入对应子树。

### 面向管理界面的配置控制面

Host 在 Loader（及 Include 根）之后显式挂载
[`ConfigEditorPlugin`](../crates/cordis-plugin-config-editor)、
[`SettingsPlugin`](../crates/cordis-plugin-settings) 与
[`PluginManagerPlugin`](../crates/cordis-plugin-plugin-manager)。分层见 [配置控制面拆分](config-surface.md)。
Loader **不**提供 `describe_config` / `mutate_config`；表单只走 `SETTINGS` → config-editor
选择的覆盖层；库存与启停走 `PLUGIN_MANAGER`（内部仍调 `CONFIG_EDITOR.set_enabled`）。
运维整表写回走 `CONFIG_EDITOR.commit_source`（其下为 `commit_entry_config`）。

分层启动使用同一个 `ConfigEditorConfig`：先 `prepare_root_include(path, &config).await?`，
再 `loader.create(entry, None, None).await?`，最后挂载 `ConfigEditorPlugin::new(config)`。
组合函数只读取配置并生成声明；非法层文档或 Loader 预检错误明确返回。
Include 初次加载中的业务生命周期失败保留为 Failed 条目，不使其后的编辑、设置、管理服务失效。
ConfigEditor 的 `apply()` 只注册服务，不执行隐式同步或重试；后续用户编辑的生命周期失败仍返回错误。

`settings.list().await` 返回可表单配置条目目录（根 Include 下非 Group）：路径、Factory、
`editable` 与 `read_only_reason`。启停库存仍走 `PLUGIN_MANAGER.list_plugins`（含 Group）。

`settings.describe(path).await` 返回 `EntryConfigView`：完整路径、Factory、管理 Schema、
脱敏 raw `base`、可选 `inherited`（类型投影）、`user` / `config` / `value`、secrets、
`editable` / `read_only_reason`、`ConfigRevision`。能描述不代表允许修改。
`base` = 写入层下方的 **raw**（输入 Schema 脱敏）；`inherited` = Catalog `project` 结果
（含 Serde 默认，序列化 Schema 脱敏），失败为 `None`，绝不把 raw 冒充解析值。
`value` 来自 Active 快照。Group 不进 Settings 目录。

`settings.mutate` 按字段来源写入 user 或 home；不可编辑路径返回 `ConfigNotEditable`。
`Unset` 只查 raw `base`：有键则 set 该值，无键则删键——不 bake 展示默认。
数组下标仍删除元素。管理 UI 标「恢复继承」。

`settings.subscribe()` / `PLUGIN_MANAGER.subscribe()` 返回 `watch::Receiver<u64>`：
`changed().await` 后 `*borrow()` 取最新代次再 `list` / `describe`；落后只保留最新，
无公开 `Lagged` / 哨兵 revision。卸载后订阅与列表返回 `LoaderUnavailable`。
编辑范围根路径只配置 `ConfigEditorConfig.include_root`。

版本令牌包含随机树实例身份与协调代次，支持 `Display` / `FromStr`，不代表授权。
应用负责自己的 HTTP DTO、身份验证和权限检查。版本检查失败返回
`ConfigRevisionConflict`。所属树的协调一旦启动，即使生命周期失败，也会让旧令牌失效；
同树无关条目的修改也会导致保守冲突。重新读取描述后再编辑，不自动重试写操作。
配置编辑一经提交便由独立任务完成；取消调用方的等待不会取消已接受的编辑或跳过
目标文档写回。Host 须注入有序 `deploy_patch_paths`、`user_patch_path`、`home_patch_path`；
相对 Include 路径仅由 Include 的来源上下文解析，不另设编辑器路径基准。

配置编辑经 `Loader::config_transaction` 串行化，同一 Loader 的直接 CRUD、配置提交与
reload 也使用该准入边界。事务回调只能使用传入的 `ConfigTransaction` 执行受控读写，
不得递归调用普通变更接口；事务不是业务副作用回滚。取消等待后仍结算，
`await_idle()` 等待该边界。不同 Loader 实例之间不共享锁。
跨 Loader / 进程通过按路径排序的 user、home 文件锁协调，覆盖完整读改写及失败恢复；锁锚点持久保留。
磁盘层与当前 Loader 已加载 patches 不同则拒绝写入；调用方显式 `CONFIG_EDITOR.reload().await`
刷新后重新读取描述，不自动重试旧表单。文件锁只约束遵守协议的写入者。
ConfigEditor 的文件读取、解析和写入在完整阻塞任务内执行；patch 文件读取 API 必须 `.await`。

表单路径约定为「先原子写入目标层，再 reconcile」；应用失败先恢复原文，再以旧声明重新协调。
`commit_source` 仍沿用「运行时先应用，再写回来源」并可能产生 `Persist`。操作返回
错误后应重新读取描述和诊断快照，不能将原来的表单认定为仍然有效。

Config 字段通过 `#[schemars(extend("writeOnly" = true))]` 标记秘密。
描述中删除秘密值，`secrets` 的路径与 `is_set` 仅表示原始配置中是否存在该字段。
未提交的秘密保留；Set 明确替换；Unset 恢复继承（或删数组元素）并重新校验完整配置。
替换父对象或数组就是替换整个值，不自动恢复被删除的秘密。数组元素含秘密时，整个数组被隐藏；根配置
整体标记 writeOnly 时整份配置隐藏，但空路径仍不可操作，建议将标记放到实际字段上。

管理 Schema 保守合并组合分支的秘密标记，展开本地 JSON Pointer 引用，并移除秘密及其
祖先相关的 `default`、`examples`、`const`、`enum` 载荷。它是安全表单描述，不是可替代
Factory 校验的完整验证器。远程、动态、循环引用、改变作用域的 `$id`，以及无法安全投影
的秘密属性模式等返回 `SecretSchema`，不静默忽略。无需另建秘密字段清单或配置存储。

`entries()`、`factories()`、`update()` 以及 config-editor 的 `read` / Loader
`snapshot_entry_config` 是受信任接口，可能包含明文配置或原始 Schema，不能原样发送到浏览器。
表单路径不会把反序列化、prepare、构造和比较中的原始错误文本作为校验错误返回；插件仍不得在
生命周期错误、panic、日志或 Schema 文字说明中拼接秘密。Loader 无法替业务代码清洗任意日志或
进程 panic hook 输出。

可运行示例：`cargo run -p cordis-plugin-include --example config_control`。示例使用临时文件，
演示禁用实例先配置、Token 脱敏与应用层版本字符串往返，不启动 HTTP 服务。

## Include（可选 crate）

`cordis-plugin-include` 不是 Loader builtin。应用须：

```rust
catalog.register(&cordis_plugin_include::PLUGIN_DEFINITION, IncludeFactory)?;
```

```toml
[[extensions]]
id = "reports"
name = "cordis:include"
[extensions.config]
path = "reports.toml"   # 相对父配置文件目录；或绝对路径
```

`reports.toml` 必须是完整 v3 `ExtensionsConfig`。若上述条目位于根 include 文件树，子条目完整路径为
`include:reports:importer`。外部改动文件后使用 `loader.subtree("include:reports")?.reload()`。
Include 支持 TOML／JSON／YAML、显式 initial 和 patches，不提供自动监听或代码 HMR。
规范化路径确定来源身份，符号链接别名也视为同一文件；重复来源与祖先循环明确失败。
文件路径、初始文件创建、0600 原子写回及完整迁移说明见 [Include 文件配置树](include.md)。

应用读取某一条目视图上的服务时使用路径：

```rust
let database = loader.entry_context("include:database")?.get(DATABASE)?;
```

同一服务域（或同一命名 isolate 槽）内的兄弟条目共享可见性，因此也可以从任一同域
`entry_context` 解析到该域内已 `Active` 的 Provider。

文件来源的变更先完成文件版本及写回往返检查、树预检与 reconcile，再委托 Include 原子写回。
不把有效树反向拆成基础层，也不另存用户 patch。预检失败（未知 Factory、
`FactoryChanged`、无效 inject/isolate、非 v3 等）零运行时变更。普通配置更新／reload 的生命周期失败
不回滚已触及节点、不提交 `desired`/revision、不由 Loader 发起写回；移动提交则保留目标声明并继续结算持久化，失败用上文 `Move` 报告。无关 Entry 继续运行。
本轮继续尝试其他独立条目，逐项记录业务生命周期错误，控制调用返回首个错误；有失败时不提交待更新热值。
内存根通过 `create()` 登记且完整预检通过的声明会保留，业务挂载失败由调用返回并标记为 Failed。
Include 子树初次加载同样保留通过预检的初始声明，不撤销树控制面或无关插件。
根 `entries()` 返回通过 `create()` 登记的声明或后续已提交的声明；普通配置失败更新不提交新目标，已提交的移动保留目标归属与声明。
来源子树 `entries()` 返回初始加载或后续成功提交的声明，
两者都不代表全部条目已 Active。
配置、Factory 预检和内部协调错误仍明确报错；父挂载上下文无效时停止其后代挂载，不转挂到根节点。
失败后的 `LoaderSnapshot` 仍包含实际已插入的 Failed/Pending 节点，即使该次 reconcile
尚未来得及提交目标排序；对同一外部配置再次 `reload()` 会重试失败的启用 Entry。
来源被外部修改时返回明确冲突；普通配置更新的写回失败返回带已生效 `LoaderSnapshot` 的 `Persist`，移动失败使用 `Move`。
`await_idle()` 等待 Loader 自己的本次 reconcile，以及 EntryTree 受管 Fiber 的 Loading / Unloading 收敛；不等待 Runtime 上与本 Loader 无关的工作，也不等待仍缺依赖的 Pending。
它返回实际状态，包括 Failed/Pending；业务生命周期错误由发起变更的返回值、条目诊断及日志报告。
Loader 关闭及内部协调错误仍返回错误。应用可另外检查自身必需条目的 Active 状态，决定是否继续启动。
