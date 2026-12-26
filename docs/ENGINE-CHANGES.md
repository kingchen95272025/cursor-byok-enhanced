# 引擎增强清单

本清单记录 `cursor-byok-enhanced` 相对归档基准（`leookun/cursor-byok` `v1.0.1`，归档 HEAD `31e9f5c`）的全部行为改动。当前增强引擎版本 **0.2.69**，对应插件 `0.3.36`（桌面端 1.0.6）。

- 来源：本仓库相对归档 HEAD 的增强提交；这些改动最初随插件联调完成，现在由本仓库直接维护与发布；
- 落点：本仓库的前三个功能提交（引擎增强、Linux 适配、锁文件补全）与一次 rustfmt 提交；
- 原则：每条改动都可以在代码中定位，并尽量配有回归测试。文档与代码冲突时以代码为准。

## 总览

| 领域 | 改动 | 主要文件 |
|---|---|---|
| 上行协议 | `data_binary` / hex 双编码；容忍 3.27 tag 7；模型无关 append 路由到本地 | `api/cursor/bidi.rs`、`api/cursor/handlers.rs`、`protocols/cursor/agent_v1.proto` |
| 请求协议 | HTTP/1.0 `RunPoll`、HTTP/2 `AgentService/Run` 双向流（transport 级单调 seqno、无模型首帧有界等待）、Agent Review bidi/poll、GetServerConfig 随协议选择放开、hudsucker 保留上游 h2 | `api/cursor/run_poll.rs`、`local_app/agent_stream.rs`、`api/cursor/bugbot.rs`、`cursor/services/server_config.rs`、`vendor/hudsucker` |
| 无头入口 | 新增 `cursor-magpie-bridge` 二进制、目录热更新、CA 初始化、生命周期 | `bin/cursor-magpie-bridge.rs`、`config.rs`、`local_app/mod.rs` |
| Statsig / 目录 | 后台任务 gate、agent host gate、djb2 十进制、本地 Computer Use gate 与 sidecar manifest、`LocalCatalogOnly`、Auto 隐藏、合并降级 | `cursor/services/analytics.rs`、`cursor/services/model_catalog.rs` |
| 子代理完成 | header 兼容、结构校验、5 分钟去重、活跃流注入 / 重放 / 唤醒、跨 transport 转发与上下文注入重定向、状态回写 | `cursor/compile/*`、`cursor/conversation/*`、`cursor/checkpoint/*` |
| MCP 大目录 | 根运行与子代理超过 8,000 tokens 时紧凑渲染（缺 `GetMcpTools` 的 mode 自动补工具定义）；规则去重；投影只保留最新 request-context | `cursor/compile/context.rs`、`cursor/compile/run.rs`、`cursor/prompting/compiler.rs`、`model/projection.rs`、`run/engine.rs` |
| 模型上下文档位 | 默认 Context 档位跟随模型声明的上下文窗口（1M → `1m`，自定义窗口用数值）；规则内容重复去重 | `cursor/services/model_catalog.rs`、`cursor/compile/context.rs` |
| 模型预设 | 控制台按模型的默认 Context / Effort / Fast 预设（`model_configs.preset_*`）；预设变体记为默认，失效回退告警，目录重建保留；请求显式 fast 参数优先 | `model/configuration.rs`、`cursor/compile/model.rs`、`cursor/services/model_catalog.rs`、`store/models.rs`、`migrations/0013_model_presets.sql`、`migrations/0014_model_preset_fast.sql`、`bin/cursor-magpie-bridge.rs` |
| 根消息编码 | 根消息 JSON 固定 `role` 首位（匹配客户端 `{"role":"user"`/`{"role":"tool"` 前缀）；旧根 Blob 按摘要比对重编码迁移 | `checkpoint/messages/encode.rs`、`checkpoint/roots.rs` |
| 编辑锚点 | 每轮 `UserMessage` 写入 `conversation_state_blob_id`（本轮开始前 state Blob，`SetBlobArgs` 下发）；复用 turn 缺锚点时 warn 自检；缺失历史 Blob 的引用边跳过 | `checkpoint/turns.rs`、`store/cas.rs` |
| 历史会话与 MCP 兼容 | 官方模型多条 opaque `reasoning.signature` 保留首个；MCP 工具按归一化名去重（`request.mcp_tools` 优先，碰撞 warn） | `cursor/checkpoint/messages/decode.rs`、`cursor/compile/context.rs` |
| 存储 | 目录原子替换；轻量内存库；端口持久化；Read 图片 Blob 同步与 Step 引用边 | `store/models.rs`、`store/sqlite.rs`、`conversation/output.rs`、`checkpoint/turns.rs` |
| Linux | 用户级证书信任判定；vendored OpenSSL | `local_app/ca/mod.rs`、`server/Cargo.toml`、`Cargo.lock` |

---

## 1. 上行协议与传输

### 1.1 `BidiAppend` 双编码（Cursor 3.29+）

**现象**：Cursor 3.29+ 由客户端 gate `bidi_append_binary_encoding_disabled`（默认关闭）控制，默认把 `AgentClientMessage` 放进 `data_binary`（tag 4）而不是 hex `data`（tag 1）。上游把 `data_binary` 视为“未抓取的协议”，返回 `InvalidArgument`。客户端丢弃这条上行消息，但下行 `RunSSE` 仍保持打开，30 秒无数据后触发 stall detector，界面提示 “Connection stalled”。

**机制**（`server/src/api/cursor/bidi.rs`）：

```text
data_binary 非空 → 原始 protobuf 字节
否则 data 非空  → hex 解码
否则             → Protocol 错误
        │
        ▼
同一个 AgentClientMessage 解码器
```

- 判断依据是字段是否为空，不是版本号或 User-Agent：客户端灰度回退到 hex 时自动走另一分支；
- 两条通道承载的是同一条消息，不维护两套协议实现；
- 解码失败时把原始字节写入 `$TMPDIR/bidi-dump-<append_seqno>.bin`，可直接用 `protoc --decode` 复现。

### 1.2 `ConversationStateStructure.plan` 移除（Cursor 3.27）

Cursor 3.27 在 tag 7 发送非长度分隔的 wire type。上游声明 `optional bytes plan = 7`，导致整条 `AgentRunRequest` 解码失败。增强版删除该字段声明；protobuf 对未知 tag 按 wire type 跳过，请求得以继续解析。

### 1.3 模型无关 append 路由到本地

**现象**：agent-host transport 可能先发送心跳、exec 结果等不含模型的 append；失败重试也会用新的 request id。上游要求第一条 append 必须选择模型，否则返回 `Protocol` 错误。

**机制**（`server/src/api/cursor/handlers.rs`）：未知且不含模型的 stream 视为本地 BYOK 流，而不是上游订阅流；日志记录 `routing model-less append to BYOK provider`。上游流总会在第一条 append 标识模型，因此不会误伤官方流。

### 1.4 后台完成通知的 parent header 兼容（Cursor 3.33）

**现象**：Cursor 3.33 的 `background_task_completion` 只带 `x-parent-request-id` / `x-root-parent-request-id`，父工具调用 id 在请求体 `BackgroundTaskCompletion.tool_call_id` 中；同一 `request_id` 的后续 append（心跳、exec 结果）完全不带 parent header。上游要求两个 header 同时存在，两种请求都被 400 拒绝，客户端把任务标为 “Stopped with error” 并约每 90 秒重试。

**机制**：

- `parent_headers(headers, fallback_tool_call_id)`：header 缺失时用请求体补全 tool call id；
- 已绑定 parent 的 transport，后续 append 复用原 parent，不再要求重复 header（`parent_known`）；
- 无法确定父 transport 的完成通知不再静默确认，而是按“客户端派发的普通 Run”在当前 transport 上执行（详见 4.4）。

### 1.5 用户消息 id 稳定化

agent-host 运行可能不给 `UserMessage` 分配 `message_id`。增强版在缺失时用文本摘要生成 `local:<base64>`（`BlobId::digest(text)`），保证重试幂等，不会产生重复回合。改动位于 `compile/break_messages.rs` 与 `compile/run.rs`。

### 1.6 请求协议兼容（HTTP/1.0 / HTTP/1.1 / HTTP/2，新旧版本）

**现象**：旧版 Grok Build 强制 HTTP/1.1 SSE（`disableHttp2: true`），3.34+ 由 `grok-agents` daemon 通过 `--http-compatibility` 选择协议；开启 HTTP/2 后 Agent 请求走 `AgentService/Run` 双向流（Connect bidi，大消息带 gzip 压缩标记），HTTP/1.0 模式走 `AgentService/RunPoll` 长轮询（`BidiPollResponse.data` 为十六进制 `AgentServerMessage`），原引擎只实现了 `RunSSE` + `BidiAppend`。

**机制**：

- `local_app/agent_stream.rs`：代理内直接处理 HTTP/2 `AgentService/Run`。按 Connect envelope 增量拆帧，支持 `0x01` 压缩位与 `connect-content-encoding: gzip`；首个 RunRequest 的模型属于本地目录时进入本地传输（逐帧复用 `BidiAppend` 的校验/路由逻辑），否则保留原始前缀并交还 hudsucker 透传上游。响应直接流式返回 OutputHub 的 Connect 帧。
- `api/cursor/run_poll.rs`：`RunPoll` 本地长轮询。OutputHub 历史回放 + 每 run 持久化 `seqno` 游标，保证跨 poll 请求序号连续；结束时返回 `eof=true` 与 Connect end-stream。上游 run 沿用 RunSSE 的转发与 generation 清理。
- `api/cursor/bugbot.rs`：Agent Review 增加 HTTP/2 `StreamBugBotAgentic` 双向流与 HTTP/1.0 `StreamBugBotAgenticPoll` 两个本地入口，复用同一 review 会话流。
- `cursor/services/server_config.rs`：读取 `CURSOR_BRIDGE_HTTP_PROTOCOL`；`auto` 与显式 `http2` 时省略 `http2_config=FORCE_ALL_DISABLED`（跟随 Grok Build 默认），`http1.1`/`http1.0` 与未设置时保持强制 HTTP/1.1 兜底（新旧客户端都读同一对 `disableHttp2`/`disableHttp1SSE` 设置）。
- `vendor/hudsucker`：内置补丁保留转发请求的 HTTP/2 版本（原版 `normalize_request` 无条件降为 HTTP/1.1），使官方模型的 h2 双向流可端到端透传；改写为本地后端的请求在处理器中显式设为 HTTP/1.1。
- `protocol/connect.rs` 与 `protocol/proto.rs`：补充零拷贝拆帧、gzip 解包与 `BidiPollRequest/Response` 类型。

### 1.7 新版 Agent WebSocket 传输兼容（Grok Build 3.34.23+ / 3.35.4，issue #32 / #33）

**现象**：Grok Build 3.34.23 / 3.35.4 在 HTTP/2 被禁用（客户端兼容模式 HTTP/1.1）时，会为 `AgentService/Run` 启用 `wss://api2.cursor.sh/agent/v1/run`（`agent.v1.AgentWebSocketProtocol`，hello / runAccepted 帧）。桥接只实现 HTTP 传输，代理把升级请求放行后 hudsucker 先回 101 再原样转发到 Cursor 官方；客户端拿不到本地模型响应，且默认 `fallbackAfterSocketFailures=false`，于是一直停在「正在重新连接…」。本机 HTTP/2 模式不启用该路径，因此未复现。

**机制**：

- `cursor/services/analytics.rs`：在 `patch_upstream` 与 `local_response` 中都调用 `disable_agent_websocket`，把 `nal_websocket_client`（原名与 djb2 哈希键 `579159465`）置为 `false`，客户端回到 `BidiAppend`/`RunSSE` 或 HTTP/2 `AgentService/Run`；
- `local_app/proxy.rs`：`handle_request` 对 cursor 主机 `/agent/v1/run` 的 WebSocket 升级返回 `426 Upgrade Required`。客户端把 426 识别为 `upgrade-refused` 并记住改走 HTTP，覆盖客户端仍缓存旧 gate 值的情况；普通 POST 与 HTTP/2 Run 路径不受影响。

**测试**：`connect` 拆帧/解压单测、`local_app::agent_stream` 本地 h2 流与官方透传单测、`bugbot` 轮询包装单测、`server_config` 协议档位单测，以及 `server/tests/protocol_modes.rs` 的 RunPoll 本地/上游端到端用例。


### 1.8 Auto-Review 分类器接管（issue #34）

**现象**：Grok Build（Cursor）3.35.4 的 Run Mode「Auto-Review」需要服务端在每次执行 Shell、MCP、fetch_mcp_resource、WebFetch 前调用分类器；桥接目录里的 BYOK 模型没有声明分类器支持，客户端不显示/不启用 Auto-Review，且桥接原本没有处理 `aiserver.v1.AiService/ClassifyAgentAutoReview`。

**机制**：

- `cursor/services/model_catalog.rs`：本地与插件模型在 `AvailableModel` 写入 `supports_smart_mode_classifier = true`（tag 45），客户端 `hasSmartModeClassifierModel()` 允许选择 Auto-Review。
- `cursor/services/auto_review.rs`：从 `RequestContext.env.smart_mode_classifier_auto_mode_enabled == true` 激活；构造 `SmartModeClassifierArgs`（Shell / MCP / fetch_mcp_resource / WebFetch 目标、工作区路径、project/user/admin auto-run instructions、最近 2 条 user/assistant 对话，8K 字符上限）。官方模式使用当前 Run 捕获的 Cursor 请求头（`authorization`/`user-agent`/`x-client-key`/`x-cursor-*`）调用 `https://api2.cursor.sh/aiserver.v1.AiService/ClassifyAgentAutoReview`（超时可配置，默认 15 秒，5–120 秒）；Magpie 模式用控制台指定的模型本地分类（默认 15 秒超时，JSON `{"decision":"ALLOW|BLOCK","reason"}`）。任何错误、空结果或非 ALLOW 判定均按 fail-closed 返回手动审批。
- `cursor/tools/codec/*`：ALLOW 写 `skip_approval=true` + `smart_mode_classifier_allowed=true`；BLOCK 写 `smart_mode_approval{request_id, reason}`（ShellArgs / McpArgs / fetch_mcp_resource / WebFetch）。
- `api/cursor/auto_review.rs`：Magpie 模式下本地响应 `POST /aiserver.v1.AiService/ClassifyAgentAutoReview`（覆盖 managed-local / 私有推理客户端直连），官方模式透传上游；`local_app/proxy.rs` 仅在 Magpie 模式下把该路径路由到本地。
- `cursor/compile/context.rs` / `cursor/services/context_sync.rs`：`UserMessageAction` / `ExecutePlanAction` 既无内联 `RequestContext` 也无 `request_context_parts` 时，通过 exec 协议 `RequestContextArgs` 向客户端请求上下文（10 秒超时回退默认上下文），修复 headless CLI 不带上下文导致 Auto-Review 不启用；`ResumeAction` 保持原行为；同步补齐 blob 模式刷新时的 `env` 与 auto-run 权限字段。
- `classify_magpie` 的 `llm_calls.call_id` 使用 UUID，避免同一 `tool_call_id` 重复分类触发唯一约束。

**测试**：`server/tests/auto_review.rs`（本地 Magpie 分类、失败 fail-closed、官方转发与鉴权头保留、无内联上下文请求上下文并应用 Magpie 审核）及 `cursor/tools` 派发/编码单测；真实 Grok Build 3.35.4 界面验证官方与 Magpie 的允许/拦截流程。

**0.2.43（issue #44）容错增强**：

- `AutoReviewConfig` 新增 `officialTimeoutSeconds` / `magpieTimeoutSeconds`（默认 15，允许 5–120，camelCase serde + `Default`，旧配置缺省自动补齐）；`retryOnce`（默认开启）与 `backup { enabled, model }`（默认关闭）。
- 官方分类器改为单次总 deadline（`tokio::time::Instant::now() + timeout`）覆盖 `send()` 与 `response.bytes()`；超时区分 `request` / `response` 阶段。错误改为结构化 `ClassifyFailure`（`Timeout{stage,limit_seconds}` / `Transport` / `Auth{status}` / `Upstream{status,detail}` / `EmptyResponse` / `Malformed` / `Reported` / `Config`）。
- `classify()` 对 `retryable()` 失败最多重试一次（`attempt_index = 1`），随后在官方无结论失败且 `backup` 启用时调用备用 Magpie 分类器；`Auth` / `Config` 不重试也不触发备用，`Success(Allow|Block)` 是结论不是失败。
- 手动审批 reason 由 `ClassifyFailureSummary::manual_reason()` 生成，写明分类来源（Cursor 官方分类器 / Magpie 分类器 / 备用 Magpie 分类器）、失败类型与耗时；`review_call` 日志包含 `source` / `error_kind` / `stage` / `elapsed_ms` / `attempts` / `fallback_used`。
- `router_with_agent_review(..., Some(upstream))` 同时把官方分类器 base URL 指向该假上游（`AutoReviewState::set_official_base`），供集成测试模拟延迟/状态码/重试。

**测试**：`server/tests/auto_review.rs`（本地 Magpie 分类、失败 fail-closed、官方转发与鉴权头保留、无内联上下文请求上下文并应用 Magpie 审核；0.2.43 新增超时阈值与可配置生效、明确拒绝不触发备用、超时重试后转备用、备用超时、401 不重试不备用、瞬时 5xx 单次重试与 `attempt_index=1`）及 `cursor/tools` 派发/编码单测；真实 Grok Build 3.35.4 界面验证官方与 Magpie 的允许/拦截流程。

**0.2.44（issue #44 补充反馈）恢复重放与审批下发**：

- `AutoReviewState` 记录最近手动审批决定（`(conversation_id, tool_call_id)` → `CachedApproval::{Block{reason}, Plain}`，TTL 10 分钟）；`review_call` 在重放同一 pending 调用时复用缓存，跳过分类器（不再二次超时），并记录 `auto review approval decision reused for resumed tool call` / `reused`。
- `RunAction::Resume` 重放 pending tool round 时记录 `resuming pending tool round from conversation state`（`run_id` / `calls` / `tool_call_ids`）；`ToolDispatcher::start` 在派发 Block / PlainManualApproval 后记录 `auto review manual approval request dispatched`（`message_id` / `reason` / `plain_manual_approval`）。
- 实验开关 `plainApprovalOnFailure`（默认关闭）：分类器**失败**转手动审批时不写 `smart_mode_approval`（`skip_approval=false` + `smart_mode_classifier_allowed=false`），走客户端默认审批卡片；明确的 ALLOW/BLOCK 不受影响。`ReviewDecision::PlainManualApproval` 已覆盖 Shell / MCP / WebFetch / fetch_mcp_resource 编码。

---

### 1.9 Checkpoint system 消息编码为字符串（issue #36）

**现象**：在 Magpie 模型中建立的会话切回官方模型（或混用模型）继续发送消息时，Cursor 报 `Invalid conversation message: System message content must be a string, got array`（`ERROR_CUSTOM_MESSAGE`）。仅使用 Magpie 模型继续对话时不报错。

**机制**（`server/src/cursor/checkpoint/messages/encode.rs`）：

- `stable_messages()` 将引擎系统提示词作为 `id="system"` 的 root message 写入 checkpoint，内容为单个 `ContentPart::Text`；
- 旧实现 `wire_content()` 对所有 `ProjectedContent::Parts` 统一输出数组 `[{"type":"text","text":...}]`。Cursor 客户端/官方后端要求 `role:"system"` 的 `content` 必须是字符串；官方模型请求会经 KV `GetBlob` 读取该 root blob 并校验，直接返回 `InvalidArgument`；
- `wire_message()` 现在对 `Role::System` 调用 `wire_system_content()`，要求单个文本 part 并输出 `Value::String`；`decode_text()` 原本兼容字符串与旧数组，已有会话可正常读取。旧 checkpoint 在受影响会话中用 Magpie 模型再发送一轮即可重写 system root 为字符串。

### 1.10 `RunSSE`/`RunPoll` 路由等待超时（issue #38）

**现象**：引擎重启（控制台改设置、升级、崩溃自愈）后，客户端对旧会话的旧 `request_id` 续接 `RunSSE`/`RunPoll`（不重发 `BidiAppend`）时请求永不返回；界面停在「Planning next moves」+ Stop，手动 Stop 后才恢复输入。新窗口 / 新分支发送新的 `BidiAppend` 会注册路由，因此正常。

**机制**（`server/src/cursor/transport/registry.rs`、`server/src/api/cursor/handlers.rs`）：

- 路由表 `local` / `upstream` 只在进程内存中；`wait_route()` 原来对未知 `request_id` 无限等待；
- `wait_route()` 现在最多等待 20 秒（`TransportRegistry::set_route_wait_timeout()` 可调，测试注入短值），等不到 `BidiAppend`/HTTP2 `Run` 注册路由时返回 `None`；
- `RunSSE` / `RunPoll` 超时后返回 HTTP 200 的 Connect `not_found` end-stream 错误帧（`route_unavailable_response`），message 为「run request is no longer available; the bridge engine may have restarted」，并记录 warn 日志（含 `request_id`、`timeout_ms`）与 trace 结束原因；客户端据此结束挂起的 run，而不是无限等待或反复重连；
- 正常「流先于 append 打开」的竞态仍在窗口内等待路由后继续。

**测试**：`server/tests/protocol_modes.rs` 新增两个未知 `request_id` 超时用例（`RunSSE` 与 `RunPoll` 均返回 `not_found` 结束帧）。

### 1.11 官方目录回退缓存（issue #40）

**现象**：官方与 Magpie 模型共存时，启动桥接后模型选择器回到 Auto；在 Grok Build 中手动关闭的官方模型（如 GPT-5.6 Sol）再次出现；客户端本地存储里该模型 `defaultOn = true`、`aiSettings.modelOverrideDisabled` 为空。

**机制**（`server/src/cursor/services/model_catalog.rs`）：

- 客户端每次收到 `AvailableModels` 响应都会把 `modelOverrideDisabled` 过滤为「当前目录中存在的 name」，缺失的官方模型禁用记录会被永久删除；读取选中模型时若其 name 不在当前目录，回退 `default`（Auto）。
- 官方共存模式下，官方上游失败、返回非 2xx 或合并失败时，`catalog_response()` 原来返回「只有本地 Magpie 模型」的 200 目录——这是一份完整目录，触发上述客户端清理逻辑。
- 现在 `AvailableModels` / `GetUsableModels` 分别缓存最近一次成功的官方目录 payload（内存 + `<data>/model-catalog/<endpoint>.bin`，30 天 TTL，记录帧格式与 `Content-Type`）：
  - 上游网络错误、合并/解帧失败、5xx / 429 / 408 时用缓存的官方目录 + 当前本地目录重新合并，日志 `using cached official catalog`；无缓存时保持纯本地回退（`using local catalog`）；
  - 401 / 403 等鉴权或客户端错误仍回退纯本地目录，不向未登录或无权限用户展示缓存的订阅模型；
  - 引擎重启后首次使用会从磁盘恢复缓存；`unary_payload()` 支持 gzip 压缩帧（flags=1）解压后合并，解压失败按合并失败处理。

**测试**：`model_catalog` 新增上游失败/5xx/429 复用缓存、401/403 不泄露缓存、引擎重启后磁盘缓存、过期缓存忽略、gzip 压缩帧合并、缓存编码往返与损坏拒绝用例。

### 1.12 HTTP/2 多流路由与无模型首帧（issue #45）

**现象**：后台完成通知与前台续聊并发时，客户端在 HTTP/2 模式下对同 `request_id` 打开第二条 Run 流或发送无模型首帧（排队 Action），前台续聊长时间无输出、工具卡缺失，桥接日志没有新 Run / 新 user 记录。

**机制**（`server/src/local_app/agent_stream.rs`、`api/cursor/bidi.rs`、`cursor/transport/{handle,inbox,registry}.rs`）：

- HTTP/2 每个 HTTP 请求的帧序号此前从 0 重新开始；同 `x-request-id` 复用且旧 transport 仍打开时，新流帧被 `OrderedInbox` 当作过期序号静默丢弃。现在 HTTP/2 帧使用 transport 级单调序号（`AUTO_SEQNO` → `TransportHandle::allocate_append_seqno`），`OrderedInbox::push` 返回 `Stale` / `Duplicate` 丢弃原因，runtime 记录 warn。
- 无模型首帧的 HTTP/2 bidi 流此前在 peek 循环等待模型直到请求体结束（永不返回响应头、无日志）。现在首个无模型帧后最多等待 `model_peek_timeout`（默认 500ms，`TransportRegistry::set_model_peek_timeout` 可调），超时按本地路由并返回响应；仍按首帧模型决定官方上游 / 本地。
- `agent_stream` 接收 RunRequest / ConversationAction 时记录 `message_type / action / conversation_id / injection_id / expected_run_id / user_message_id`，与 HTTP/1.1 `bidi append received` 对齐。

### 1.13 RunRequest 动作分类、取消路由与无正文诊断日志（issue #45 / #46 / #47）

**现象**：0.2.98 后用户观察到旧 Run A 取消后，请求 B（`action="other"`、run_id 指向 A）恢复 pending tool round；前台追问已显示但无回复、messages 表无新 user 记录。随后点击 Stop 后该 Run 仍持续发起模型调用与工具轮次，未见取消记录。

**根因**：`compile::action` 只识别 4 种动作（UserMessage / BackgroundTaskCompletion / ExecutePlan / Summarize），其余动作一律落入默认分支（`starts_turn=false` → `RunAction::Resume`），包括携带用户文本的 `InjectContextAction` / `StartPlanAction` / `SubscriptionNotificationAction` 与 `CancelAction`。追问放在 RunRequest 的 `InjectContextAction` 中时会被整体忽略并重放 conversation_state 中的旧 pending 工具轮；同时 `action_conversation` 仅支持 transport 绑定或 InjectContext `expected_run_id`，无绑定取消流被静默丢弃。`bidi::trace_metadata` 未映射其余动作，日志只显示 `action="other"`。

**机制**：

- `compile::action` 改为穷尽分类：`InjectContextAction`（User/System Context，事件 `inject-context:<id>`）、`StartPlanAction`、`SubscriptionNotificationAction` 作为新 turn 编译；仅 `ResumeAction` / 无 action / `GoalContinuationAction` 走 `RunAction::Resume` 并允许重放 `conversation_state.pending_tool_calls`；`CancelAction` / `CancelSubagentAction` 交由 runtime 作为取消动作处理；`ShellCommandAction` / `BackgroundShellAction` / `BackgroundSubagentAction` / `AsyncAskQuestionCompletionAction` 返回显式 Protocol 错误（`unsupported Cursor RunRequest action: ...`），不再静默重放旧工具。非 Resume 动作携带 `pending_tool_calls` 时记录 `ignoring pending tool calls from conversation state for non-resume action`。
- runtime `RunRequest` 分支识别 `CancelAction` / `CancelSubagentAction` 并直接调用 `handle_conversation_action`（不启动新 Run、不调用模型），新请求流处理完后正常结束。
- `action_conversation` 新增 request id / run id 别名兜底（`request_conversation` 映射）：取消等动作可从旧 request id 的新流定位到会话并转发到活跃 transport；完全无法归属的取消记录 `cancel action dropped: no conversation binding` 并丢弃，不误取消其它会话。
- 取消原因日志覆盖：同 transport 新 generation 取代、跨 transport `activate` 接管、transport 断开、命令通道关闭、引擎关闭；取消动作全路径记录收到 / 解析来源 / 转发 / 应用到 run / 丢弃。
- 运行结束后的迟到 `ExecClientMessage` 被忽略并记录 `ignoring exec client message for a run that is no longer running`，不会重新激活运行。
- 无正文诊断日志：接收（`request_run_id`、精确 action 变体、`injection_id`、`expected_run_id`、`user_message_id`、`pending_tool_calls`、`turns`、`root_messages`）；排队/投递（`queueing runtime message for active run delivery`、`message delivery result`、`runtime message delivery finished`、`conversation has no active run; queueing message for next generation`、`taking queued messages for the next generation`、`runtime message delivered to active run`、`breaking active model cycle/tool round for newer message`）；模型上下文（每轮 `model context prepared`：角色计数、最近 6 条消息 ID、`trailing_user_message`、`continue_tail`；`initial runtime messages committed`）；工具轮派发（`dispatching tool round to client transport`：`request_id` / `round_id` / `tool_call_ids`）。

**测试**：`server/tests/resume_and_cancel.rs` 覆盖 InjectContext/StartPlan 新 turn、未支持动作拒绝、RunRequest Cancel、别名取消恢复工具轮并忽略迟到结果、无绑定取消不误取消、跨 transport 追问打断恢复工具轮；既有测试全部通过。

## 2. 无头入口与生命周期

### 2.1 `cursor-magpie-bridge`

`server/src/bin/cursor-magpie-bridge.rs` 是独立二进制，不打开桌面端数据库，也不写 Cursor 设置：

```text
参数：
  --version          → 输出 0.2.69
  --help / 无参数     → 用法
  --init-ca          → 初始化本地 CA（不修改系统信任）
  CONNECTION.json    → 正常启动（models 可为空数组，model 可为空字符串）
环境：
  CURSOR_BYOK_DATA_DIR 必填、绝对路径
  CURSOR_BRIDGE_OFFICIAL_UPSTREAM 可选（仅测试/诊断）：http://127.0.0.1|localhost 回环地址，把官方透传改指向本地模拟上游；非回环、https 或带认证/查询的地址在启动前被拒绝
```

启动流程：校验目录（允许空目录待机）→ 读取并校验 connection.json → 建立 Store（默认文件库 / 轻量内存库）→ 写入或清除默认模型哈希并原子替换模型目录 → 构建 provider / plugin / transport registry → 启动后端 axum 服务（`127.0.0.1:0`）→ 启动本地 TLS 代理 → stdout 输出就绪事件。

### 2.2 目录校验与热更新

`catalogue()` 的校验：

- `gateway` 必须是 `http://` 且 host 为 `127.0.0.1` / `localhost` / `[::1]`，不带用户名、密码、query、fragment；
- `key` 非空；`models` 可为空数组（无供应商模型时的待机状态）；`model` 可为空，非空时必须存在于 `models`；
- `id` 不得重复；
- `endpoint` 映射：空 → OpenAI（历史默认 Responses）、`chat` → `/v1/chat/completions`、`responses` → `/v1/responses`、`anthropic` → Anthropic Messages；`anthropic` 同时写入 `anthropic_thinking_effort: "none"`，桥接模型不继承桌面端的 `xhigh` 默认，只透传 Cursor 请求里的 effort / thinking；
- 目录顺序沿用 `effective.json`（控制台 `modelOrder` 应用后的顺序），不再把选中模型强行排到第一位；
- 选中模型（`connection.json` 的 `model`）写入 `service_settings.bridge_default_model_hash`，`GetDefaultModel` / `GetDefaultModelForCli` 优先按该哈希选择默认模型，哈希不存在或失效时回退目录第一行；`model` 为空时清除该哈希（空目录时默认模型为空）；
- `display_name`：默认保留 Magpie 完整标签「模型名 · 供应商」（同名模型可凭供应商区分），仅剥离末尾等于模型 ID 的段（`Opus · routing group · group/opus` → `Opus · routing group`），空名回退 `id`；`alias: true`（控制台自定义显示名）原样显示、不追加供应商；`group_name = "Magpie"`；`User-Agent = cursor-magpie-bridge/0.2.69`。

运行期间每 2 秒读取连接文件：内容变化且校验通过才更新默认模型哈希并调用 `replace_bridge_models` 原子替换；空目录会清空模型表并允许待机；失败保留上一份完整目录并输出 `catalogue update failed`。成功输出 `{"event":"catalogue","models":N}`。首次启动时若目录为空，输出 `ready` 的 `models` 为 0，后续 Magpie 写入模型目录后按同一热更新路径加载。

### 2.3 生命周期

- **stdout 只承载事件**：`ready` / `catalogue` 两类 JSON 行；所有 tracing 日志写 stderr，避免污染父进程的 ready 解析；
- **stdin 守护**：独立线程阻塞读取 stdin，EOF 时触发退出；父进程死亡不会留下孤儿 TLS 代理；
- **信号**：`Ctrl-C`、`SIGTERM` 优雅退出；退出时停止代理、关闭 registry、取消 axum 服务。

### 2.4 轻量模式与端口复用

`CURSOR_BRIDGE_RUN_MODE=lite` 时使用 `Store::connect_lite()`，只保留核心转发与会话状态，默认模式路径不受影响：

- SQLite 内存库使用**单连接**常驻池（`max_connections=1`，不回收），避免 shared-cache 表级锁返回 `SQLITE_LOCKED`（不走 `busy_timeout`），也降低内存与调度开销；
- 迁移、查询、工具轮次、压缩（`latest_context_usage` 锚点）与普通模式一致，但不创建/写入 `bridge.db`；
- tracing 诊断在轻量模式下仅保留 `cursor_server=error`（正常转发零日志，stdout 的 `ready` / `catalogue` 事件不变）；迁移阶段跳过 `log_sqlite_state` 等诊断查询；官方目录缓存只保留内存副本，Agent Review 统计文件与 bidi 解码失败转储不落盘；
- `CallRecorder` 仅保留每次模型调用的 `start` / `usage` / `finish` 最小记录；不记录请求体、响应头、首字/首有效响应计时与响应分片，不产生分片缓冲与定时任务；
- `CursorTraceService` 不启动 worker，trace recorder 初始即 DISABLED，事件零分配；
- 内存库无法记住端口；由插件托管时通过 `CURSOR_BRIDGE_PROXY_PORT` 传入上次端口，自托管可直接设置该变量；端口被占用时由代理监听器回退随机端口并重新持久化。

### 2.5 CA 与仅代理模式

`initialize_bridge_ca()`（`local_app/mod.rs`）只调用 `CaManager::initialize_local()`，不安装系统信任。`CursorHarness::start_proxy_only()` / `stop_proxy_only()` 把“只运行回环代理”从桌面 Harness 中拆出：

- 启动前要求 CA 状态为 `Ready`，否则拒绝启动；
- 代理端口优先复用 Store 中持久化的端口；
- 不触碰 Cursor 设置、账号或桌面进程。

---

## 3. Statsig、模型目录与渲染

### 3.1 Statsig gate

`cursor/services/analytics.rs` 在本地 bootstrap 与上游 bootstrap 两条路径同时设置：

| Gate | 值 | 原因 |
|---|---|---|
| `long_running_jobs` | `true` | 客户端只有在该 gate 开启时才派发后台任务完成通知 |
| `agent_store_sync_client` | `true` | 本地 agent host 需要把后台会话同步回渲染进程 |
| `cursor_agent_host` | `true` | 启用本地 agent-host 拓扑以管理后台子代理会话 |
| `agent_host_local_loop` | `false` | 避免切换到尚未实现的 `RunInferenceRunRequest` 本地循环 |
| `nal_agent_retries` | `true` | 保留上游已有的重试行为 |

每个 gate 同时写入**字面名**与 **Statsig 哈希键**：workbench 先查字面名再查哈希键，Molten 只查哈希键；缺任意一条都会静默回落到上游值或默认值。

本地回退还会在读到本机已安装的 Computer Use sidecar（`~/.cursor/computer-use-sidecar/installed.json` 的 `manifestUrl`，或 `CURSOR_BRIDGE_COMPUTER_USE_MANIFEST_URL` 覆盖）时追加 `local_computer_use=true` 与 `local_computer_use_sidecar_manifest` 动态配置（`darwin` / `win32.{x64,arm64}`），使自身没有真实 Cursor 账号的虚拟账号也能注册自带的 `cursor-computer-use` 扩展；没有 manifest 时 gate 保持关闭（见 4.21）。

### 3.2 djb2 修正

Cursor 客户端称该哈希为 `djb2`，但实际算法是 `hash * 31 + charCode`（UTF-16 code unit），截断 32 位后以**十进制**字符串作为键。旧实现使用 `5381 * 33 ^ c` 的 base36，键不匹配。增强版：

- 使用正确算法与十进制输出；
- 本地 bootstrap 的 `hash_used` 返回 `"djb2"`（上游为 `"none"`，导致所有哈希键查找 miss）；
- 日志记录 `source`、`hash_used` 与 gate 列表；
- 单元测试固定了 5 个 gate 的哈希值。

### 3.3 `LocalCatalogOnly` 与 Auto 隐藏

默认模式下，路由器额外挂一层 `LocalCatalogOnly`：

- `AvailableModels` / `GetUsableModels` 完全不请求上游，只返回本地 Magpie 目录；
- 响应 field 15 写入 `display_configuration`：`hide_routed_model_view = true`，并附带**空的** `named_view_to_routed_model_view_no_button`（NoButton）。空消息必须显式编码存在，才能覆盖客户端缓存的 Auto 控件；
- 测试断言 `bridge must not fetch a subscription catalogue`，即登录与上游可用与否都不轮询订阅目录。

### 3.4 官方目录合并模式

`CURSOR_BRIDGE_OFFICIAL_MODELS=1` 时不挂 `LocalCatalogOnly`：

- 上游目录原样透传，Magpie 模型追加其后；
- 不再注入 `display_configuration`，Auto 视图随官方响应恢复；
- 官方模型请求因 `model_hash` 查表未命中而原样转发上游；Magpie 模型仍走本地 provider。

### 3.5 合并失败与上游失败降级

`catalog_response()` 在合并/解帧失败、上游网络错误、5xx / 429 / 408 时，优先用最近一次成功的官方目录缓存与当前本地目录重新合并（日志 `using cached official catalog`）；没有缓存时回退本地目录（`using local catalog`），而不是把 500 抛给客户端导致模型菜单整体不可用。401 / 403 等鉴权或客户端错误不读取缓存，始终保持纯本地回退。缓存落盘于 `<data>/model-catalog/<endpoint>.bin`，30 天过期，引擎重启后仍可兜底。细节见 1.11。

### 3.6 短名只动渲染层

`short_name()` 取 `name` 第一个 ` · ` 之前的部分，避免 Magpie 的 `模型名 · 路由组/提供商` 变成三段长名。`display_name` 之外的两个字段不动：`tooltip_data` 仍为 `Magpie / <id>`，`model_id` 参与哈希与路由，保持原值。

### 3.7 默认 Context 档位跟随模型声明窗口（issue #55，0.2.55）

**现象**：模型在 `effective.json` 与 `model_configs` 声明 `context = 1,000,000`，但模型选择器未手动调整 Context 档位时，日志解析为 `context=200000`，压缩预算仅 180K。

**机制**（`cursor/services/model_catalog.rs`）：

- `DEFAULT_CONTEXT = "200k"` 原先对所有模型固定，`is_default_max_config` / `is_default_non_max_config` 与显示名后缀都按它判断；客户端默认变体因此发送 `context=200k`，`compile/model.rs` 解析后 `configuration.rs::configure()` 以请求参数优先，覆盖了 DB 的 1,000,000。
- 新增 `default_context_value(context_window_tokens)`：与标准档位（`200k` / `356k` / `500k` / `800k` / `1m`）精确匹配时取该档（1M → `1m`、500K → `500k`），不在标准档位内时取 `context_options()` 追加的自定义数值字符串（如 `128000`），未声明窗口时保持 `200k`。
- `model_variants()` / `model_variant()` 接收每模型的默认档位：`is_default_*` 只标在「默认档位 + `high` + 非 Fast」变体上，默认变体的显示名不带档位后缀，其余档位照常展示 200K / 1M 等后缀；`available_plugin_model()` 无声明窗口，仍以 `200k` 为默认。
- 用户手动选择其他 Context 档位仍以请求参数为准，`configure()` 的「请求优先」语义不变。

---

## 4. 后台子代理完成链路

### 4.1 完成通知进入运行时

上游把 `BackgroundTaskCompletionAction` 当作 unsupported action 丢弃。增强版：

- `ConversationAction::BackgroundCompletion` 编译为运行时事件；
- 活跃流上收到完成通知：注入 `RuntimeAction::BackgroundCompletion`，按工具轮次中断并继续对话（`conversation/output.rs`）；
- 流已结束：用完成通知重放上一份请求，启动新的 generation（`conversation/runtime.rs`）；
- 会话结束时把 assistant 最后文本写入 `TurnCompleted { final_text }`，用于生成完成通知的 detail。

### 4.2 结构校验先于去重

`validate_background_completion_structure()` 在任何状态变更前执行：

- 每个 completion 必须有 `tool_call_id`；
- `(kind, tool_call_id)` 在批内不得重复；
- 未知 kind / reason 直接拒绝。

这样，被拒绝的批次不会占用后续修正重试所需的去重槽。只有 `TaskFinished` 的 completion 会消耗去重槽；`TaskProgress` 与 reparent 通知共享 tool call id，但不会提前占位。

### 4.3 子代理 id 恢复

客户端重试时可能省略 `subagent_id`。checkpoint 在 Task 调用派发时已把父 tool call id 绑定到子代理（`subagent_id_for_tool_call()`），完成通知可据此恢复；无法恢复才拒绝。

### 4.4 三条完成路径

```text
completion 到达
├── 活跃 Run 正在 Running → 注入运行时 → 打断当前 round → 继续父对话
├── 有上一代 request，流空闲 → 原 request + completion action 重放 → 新 generation
└── 无 parent header，客户端自行派发 → 当前 transport 当普通 Run 执行
```

服务端主动唤醒保留为兜底：子代理登记为后台任务后，parent transport 仍存活时可通过 `WakeBackgroundCompletion` 命令唤醒；唤醒期间新到的 completion 合并进下一次唤醒（`wake_pending`），不会并发启动相互竞争的 generation。父 transport 已结束时则不再推送，交由客户端自行派发。

### 4.5 5 分钟幂等去重

`ConversationRegistry` 维护 `conversation_id + tool_call_id → Instant`：

- 完成通知**入队后**才记录（`mark_background_completion`），被拒绝的批次不占用槽位；
- 同一 completion 在 5 分钟内重发视为 duplicate；
- duplicate 若落在自己的新 transport 上，`FinishDuplicate` 正常结束该 `RunSSE`，不触碰仍在运行的原始请求；
- duplicate 若共享原 transport，直接返回 200 空确认，避免截断原请求。

### 4.6 checkpoint 状态回写

`record_subagent_completions()` 把 `BackgroundTaskStatus` 映射为 `SubagentRunStatus`（Success / Error / Aborted），写入 `completed_timestamp_ms`、`completion_reason`，并刷新子代理状态的 `last_used_timestamp_ms`。否则 checkpoint 永远报告 `Backgrounded`，Cursor 显示为 Stopped。

### 4.7 前后台语义取并集

`Task` 工具结果渲染（`tools/tool_call_result/exec/render.rs`）：

```text
is_background =
  !subagent_sync
  && (客户端 background_reason != Unspecified
      || 模型参数 run_in_background == true)
```

任一信号为真即按后台处理，避免异步模式被降级；模型显式同步且客户端同步完成时，结果直接回到模型循环，不经过后台状态机。

### 4.8 同步子代理模式

`CURSOR_BRIDGE_SUBAGENT_MODE=sync` 时：

- 下行 `TaskArgs.run_in_background` 强制为 `false`，由客户端内联执行；
- `is_background` 恒为 false；
- 同步子代理不会登记为后台任务，完成通知也不会再唤醒父会话，防止答案执行两遍。

### 4.9 回合结束与空闲窗口

父回合在后台子代理仍运行时也正常结束，不再为了等待服务端推送而长时间挂起。`CONTINUATION_IDLE_TIMEOUT` 为 2 秒：回合结束后 transport 很快释放，避免输入框长期停留在运行态；完成通知由客户端在新 transport 上派发（主路径），服务端唤醒仅在 parent transport 仍存活时兜底。

### 4.10 后台完成与前台续聊并发（issue #45）

**现象**：后台任务结束前后用户发出新指令并又发「继续」，前台显示两条用户消息与 `Taking longer than expected…`，无新工具卡；桥接持续执行后台完成触发的 Run 与工具轮，但没有新 user 记录 / 新 Run。

**机制**：

- `handlers.rs` 无 parent headers 的后台完成改记 info（`client-dispatched background completion has no parent headers; running on its own transport`），不再输出误导性的 `rejecting ...` WARN；真正不完整 parent headers 仍 WARN 拒绝。
- `ConversationRegistry::ActiveRun` 记录拥有者 `TransportHandle`，`activate()` 取消旧 Run 时记录 previous run/request；保留 request id / run id → conversation 别名（容量 1024），旧 transport 关闭后仍能归属同会话。
- 非 owning transport 上的 ConversationAction 通过 `TransportCommand::ForwardAction` 转发给活跃 transport（`UserMessageAction` / `BackgroundTaskCompletionAction` / `InjectContextAction` / `CancelAction` / `CancelSubagentAction`），不再因本地没有 generation 被静默忽略。
- 同 conversation 的 `InjectContextAction` 若 `expected_run_id` 指向旧 run，重定向到当前活跃 request_id（`retargeting context injection to active conversation run`）；不同 conversation 或未知 run 仍拒绝并记录 `context injection rejected`。
- `RuntimeAction` 携带来源 transport；注入/用户消息按 `injection_id` / `message_id` 去重，`context_injection_queued / delivered / rejected` 与 `user_message_appended` 事件同时回发来源流与拥有者流；重复用户消息记录 `duplicate user message action ignored`。

**测试**：新增 `inbox` 单测（Stale/Duplicate）、`agent_stream` 无模型首帧与同 request_id 第二流用例、`interrupt` 的 InjectContext 同 conversation 重定向与非 owner transport 转发/状态回显集成用例。

### 4.11 取消结清、Resume 守卫与用户消息不丢（issue #45/#46/#47，0.2.49）

**现象**（0.3.1 复现）：

- 场景 B：旧 Run 在 Shell 工具轮等待时被取消后 `pending_tool_calls` 保留；4 分钟后带旧 `conversation_state` 的 `ResumeAction` 触发 `resuming pending tool round from conversation state`，原样重放已派发过的 Shell，客户端不响应，Run 在 `provider_call_index=-1` 停留 17 分钟，前台追问因客户端认为有活跃 Run 而本地排队。
- 场景 A：取消后 60ms 起的 `background_task_completion` 作为独立 root Run 继续旧任务；旧 pending 工具轮被 `ignoring pending tool calls from conversation state for non-resume action` 丢弃；前台追问（InjectContext/跨流）在不同窗口（prepare / finalizing / 无活跃 run / expected_run_id 不可解析）被拒绝或静默丢弃；被拒绝的 `injection_id` 占用去重名额导致同 id 重试永久忽略；closing 时入队 pending 的消息无人消费。
- 轻量模式：0.2.47/0.2.48 的单连接内存库在 SQLx 丢弃并重建连接（被中止的查询会留下不一致连接，触发 `check_idle_conn` ping 失败）后打开一个全新的 `:memory:` 空库，随后出现 `no such table: runs / conversation_checkpoints`，取消后的注入直接失败。

**机制**：

- **取消结清**（`run/tool_round.rs`）：取消（`RunCommand::Cancel` / cancellation token）对未完成调用逐个 `commit_tool_result` 为 interrupted（`pending tool call settled as interrupted`，`resolved_by_client` 标记客户端 resolutions），取消路径不挂 checkpoint barrier（不让 Blob ack 阻塞 canceled 结束帧）；`BreakMessages` 路径复用客户端 `UserMessageAction.interrupted_pending_tool_call_resolutions`；`CancelAction` 的 resolutions 经 `RunHandle::cancel_with_resolutions` 传入。`tools::interrupted_resolution_text` 复用正常 Shell 结果渲染，`TaskResult` 取 suffix/error。
- **Resume 守卫**（`compile/run.rs`）：`decode_pending_round` 区分 resume（严格）与新 turn（容忍并告警）；`store::pending_call_records` 按 conversation + call_id 查询 `tool_round_calls` 状态。纯只读调用（Read/Grep/Glob/ReadLints/WebSearch/WebFetch）允许重放；含副作用工具或已有 store 记录时不重放：优先客户端 resolutions → store 已完成结果 → `interrupted before it returned a result`，并可用 `settled_store_head`（head checkpoint 已包含全部结果时）作为 base；新 turn 的旧 pending 编成 `cursor-pending:<digest>` assistant + tool 消息写入 `initial_messages`（若 base 已含结果则跳过，不重复）。
- **Resume 看门狗**（`run/tool_round.rs`）：`resumed` 轮次带 120 秒（`CURSOR_BRIDGE_RESUME_TOOL_TIMEOUT_MS` / `set_resume_tool_timeout`）超时：结清剩余调用、发送 `RunEvent::ToolRoundTimedOut`（output 侧 `interrupt_for_message` + `codec::abort`，迟到结果被 `is_interrupted` 丢弃）、继续模型循环；所有工具轮每 30 秒记录 `tool round still waiting for client tool results`。
- **投递不丢**（`conversation/runtime.rs`）：`RuntimeAction` 投递只判断 generation 的 `runtime_actions` 通道是否存活（覆盖 prepare/finalizing）；失败时 `start_request_for_action` 依次回放当前请求或 registry 记住的会话请求模板；`ForwardAction` 接受 `Start`；`InjectContextAction` 在投递前把同会话别名的 `expected_run_id` 重定向到本 transport 的 request id，无法归属或指向其它会话仍拒绝；`spawn_run_request` 额外记录 `prepared.run_id`（`<request_id>:<hex>`）别名；`RunFinished(TurnCompleted)` 检测 `registry.has_pending` 并以最近请求启动下一代；`cancel_with_resolutions` 同时覆盖 `prepare` 阶段（无 RunHandle 时取消 superseded 并发送 canceled RunFinished）。
- **去重**：`output::forward_injection` 的拒绝路径不再 `insert(injection_id)`；同 id 重试可被重新评估。
- **诊断**：`bidi::interrupted_resolution_summary` 在 `trace_metadata` 输出 `interrupted_resolutions` / `resolution_tool_call_ids`（仅 id）；`handlers.rs` / `agent_stream.rs` 接收日志带同样字段；`CURSOR_BRIDGE_LOG_FILTER` 允许轻量模式在不切换存储模式时打开 INFO 日志。
- **轻量内存库**（`store/sqlite.rs`）：`connect_lite()` 使用 `file:magpie-lite-<pid>-<seq>?mode=memory&cache=shared` + 进程级锚点连接（`Store::lite_anchor`），连接池重建连接时仍共享同一库；`lite_store_keeps_schema_and_data_when_the_pool_replaces_its_connection` 覆盖强制关闭唯一连接后的查询。

**测试**：`resume_and_cancel.rs` 新增 6 项、`resume_timeout.rs` 1 项、`store::sqlite` 1 项；全量 `cargo test -p cursor-server` 通过。

### 4.12 历史图片解码与提交信息直连（issue #48 / #50，0.2.50）

**现象**：

- issue #48：含历史截图的长会话 Fork 后，在分支里用 Magpie 模型发送纯文本追问，`compile::prepare` 反复失败 `protocol error: Cursor message is missing image`（同一 `user_message_id` 两个 Run 各重试 4 次，0 次模型调用）。
- issue #50：经桥接在 Cursor 源码管理面板点击「AI 生成提交信息」稳定报 `[unknown] HTTP 525`，关闭桥接直连正常。

**机制**：

- **直连提交信息误走 Tab 服务（#50）**：提交设置为空 `model_id`（直连）时，`commit_message::forward_direct` 复用了 `tab_settings().service_url()`；默认 `TabMode::Public` 指向公共 Tab 服务 `https://tab.leokun.cn`，`WriteGitCommitMessage` 被转发到该主机并收到 Cloudflare 525（实测 `tab.leokun.cn` 的 `/` 与 `WriteGitCommitMessage` 均返回 525）。直连语义与 Tab 设置无关：修复后直接 `proxy::forward`，按代理写入的 `x-server-upstream-url` 回到原始 Cursor 主机（无头模式回退 `CursorProxy` 上游）；Tab 设置只作用于 Tab/CPP 路由。转发日志新增 `upstream_host`。
- **历史图片形态不识别（#48）**：Cursor 客户端在 checkpoint root 消息中把 AI-SDK 图片字节序列化为 `{"type":"image","image":{"__type":"Uint8Array","hex":"..."},"mimeType":"image/..."}`；引擎 `messages::decode` 原先只接受 `image` 为 base64 字符串，`required_string(part, "image")` 对 JSON 对象返回 `None`，报 `Cursor message is missing image`。图片本体内联在 hex 中，并非 blob 缺失；引擎自己写入的 checkpoint 用 base64 字符串形态，所以自写自读正常，Fork 后分支首次以 BYOK 水合客户端原始 root 消息才触发。`decode.rs` 现兼容 `Uint8Array` hex（`__type`/裸 `hex`）、data URL、旧 base64 字符串、`data` 字段（base64/字节数组）以及 `mimeType`/`mediaType` 回退；编码端仍写 base64 字符串，保持已发布 root 前缀稳定。
- **工具结果图片**：`decode_tool_result` 解析 `experimental_content` 中的图片到 `provider_parts`（仅含图片时保留，纯文本保持原形态）；`ToolResultContent.provider_parts` 非空时随消息持久化，`encode.rs` 将工具结果图片按 `{"type":"image","data":base64,"mimeType":...}` 写回 `experimental_content`，保证 hydrate → store → 模型请求与 checkpoint 往返不丢图。旧版持久化时被丢弃 `provider_parts` 的同一工具结果消息，导入时仅在其余字段完全一致时一次性补全，真正的消息内容冲突仍报错（`store/messages.rs`）。
- **诊断与容错**：`hydrate_messages` 在解码/查找失败时记录 `root_message_index`（1 起）、`blob_id`、`part_index`、`image_encoding`、`lookup_result`（`client_missing` / `timeout` / `client_error` / `decode_failed`）与 `timeout_ms`；`compile/images.rs` 记录 `message_id`、`image_index`、`image_reference`（`data` / `blob_id` / `blob_id_with_data` / `missing`）、`lookup_result`（`client_missing` / `timeout` / `client_omitted` / `empty` / `found`）与 `mime_type`，不记录图片字节或正文；故障日志使用 `error` 级以保留在轻量模式。`BlobSynchronizer::get_with_retry` 仅在客户端返回缺失（`None`）时 250ms 后重试一次；`GET_TIMEOUT` 超时单列 `Error::BlobTimeout`（映射 `unavailable`）。历史 root 消息缺失或历史图片无法解码返回 `Error::Attachment` → Connect `failed_precondition`（非重试），错误文本指出 root 消息序号、Blob 与需处理的附件；当前轮 `SelectedImage` 缺 blob/缺 payload 仍为 `invalid_argument`，错误文本附 message id / image index / Blob 提示。

---

## 5. MCP 大目录与请求上下文投影

### 5.1 紧凑渲染

`compile/context.rs`：

- 完整 MCP 目录估算超过 `MCP_CATALOG_COMPACT_TOKENS = 8_000` 时进入 Compact（根运行与子代理相同；不再仅限子代理，issue #55）；
- Compact 输出 server 标识、工具名与首行用途（最多 120 字符），省略 `<input_schema>` 与 `<definition_path>`；
- 引导模型先调用 `GetMcpTools` 获取参数 schema，再调用 `CallMcpTool`；
- 小目录保持 Full 渲染；
- `compile/run.rs` 在 Compact 运行的 prompt 工具集缺少 `GetMcpTools` 时（Ask / Plan / Debug / Multitask 的静态清单未声明该工具），从内置工具目录补入 `GetMcpTools` 定义，保证精简引导可执行；普通运行的工具清单与 `prefix_stability` 摘要不变；
- 客户端不一定会设置 `enabled` 标志，阈值判断不依赖它。

**issue #55 场景**：根会话声明 481 个 MCP 工具、约 1.9MB `request-context`（其中 `<mcp_meta_tools>` 1.69MB、单工具完整 `input_schema` 约 32 万 tokens），达到 200K 档位预算 180K 上限后压缩无法收敛。紧凑渲染把目录降到名称 + 120 字符用途，`request-context` 投影远低于预算，同时旧会话通过 `request_context_override` 直接替换投影文本。

### 5.2 投影只保留最新请求上下文

`model/projection.rs` 的 `project_request_context_once()`：

- 模型输入中只保留**最新一条** `request-context:*` 消息；
- 可选的 `request_context_override` 只替换模型面对的那一份文本（紧凑目录），用于预算与压缩校验；
- 持久化的旧消息不被改写，旧目录不会反复进入后续回合；
- `RunEngine` 在普通投影、压缩替换与预算校验三处统一使用该投影。

### 5.3 规则内容去重（issue #55，0.2.55）

多仓库工作区会把内容完全相同的规则在 `rules` / `non_file_rules` / `cloud_rule` 中重复下发 2~5 次。`compile_context()` 现按 `trim()` 后内容去重并保持客户端顺序，空内容与 skill 内容过滤规则不变，避免重复 `<user_rule>` 抬高固定的 request-context 底噪。

---

## 6. 存储

### 6.1 目录原子替换

`Store::replace_bridge_models()`：

- 输入非空；逐条规范化并计算 `model_hash`；重复 hash 拒绝；
- 单事务内先把 `llm_calls.model_hash` 置空，再清空并重建 `model_configs`，避免外键约束阻塞目录更新；
- 任何一条非法都会回滚，保留上一份完整目录。

### 6.2 轻量内存库

`Store::connect_lite()` 使用稳定的命名共享内存库 + 进程级锚点连接（0.2.49 起）：

- URI 形如 `file:magpie-lite-<pid>-<seq>?mode=memory&cache=shared`，`shared_cache(true)`、`min_connections(1)`、无 idle timeout、无 max lifetime；
- 额外打开一条不参与查询的 `SqliteConnection`（`Store::lite_anchor`）持有到进程结束：即便 SQLx 丢弃并重建连接池连接（例如被中止的查询留下不一致连接），新连接仍打开同一个库，schema 与已提交数据不丢（0.2.47/0.2.48 的 `sqlite::memory:` 会在重建后得到空库并报 `no such table`）；
- 不使用 WAL，journal mode 为 memory；
- 普通模式保持 WAL、`cache_size=-8192`、`mmap_size=64MiB`。


### 6.3 Read 图片 Blob 同步与引用边

**现象**（issue #28）：Agent 通过 `Read` 读取本地图片后，模型能看到图片并作答，但 Cursor 聊天窗口的工具卡片显示裂图。`molten.log` 在 `attachment-blob ... retry=20` 后报 CSP/CORS 拦截。

**机制**：

- 客户端在 `ExecClientMessage` 的 `ReadResult` 中以 `Output::Data(bytes)` 回传图片字节；`forward_completion` 原先只调用 `Store::put_blob` 写入本地 `bridge.db`，随后 `persist_read_image` 把 `ReadToolSuccess.output` 改写为引用式 `DataBlobId`；
- 该 Blob 从未经 `KvServerMessage::SetBlobArgs` 同步给 Cursor，客户端 `getSessionBlobs` 查不到，`mg-media://media/<session>?src=attachment-blob:<hex>` 渲染失败；
- 现在图片 Blob 先经 `BlobSynchronizer::persist` 落本地并同步客户端（等 `SetBlobResult`），成功后才改写为 `DataBlobId`；同步失败时保留内联 `Output::Data`，只挂载模型侧图片引用，Run 不受影响；
- checkpoint 的 Step Blob 在持久化时提取 `DataBlobId` 建立 `BlobEdge`（`read_tool_result.success.data_blob_id`），避免 `clear_statistics` 清理 trace 时误回收仍被 Turn 引用的图片 Blob。
- 同步成功记录 `synchronized Read-tool image Blob to Cursor`（路径、字节数、BlobID）；已 ack 的 Blob 在进程内去重，同一图片重复读取只发送一次。

---

## 7. Linux 适配

### 7.1 用户级证书信任判定

`local_app/ca/mod.rs` 在 Linux 上按三级信号判断 CA 是否已受信任：

1. 系统锚点文件内容与当前 CA 一致（兼容已运行 `update-ca-certificates` 的用户）；
2. `$XDG_CONFIG_HOME/Cursor/argv.json` 或 `~/.config/Cursor/argv.json` 的 `certificate-authority` 指向当前 CA；
3. `CURSOR_BYOK_DATA_DIR/ca/trusted.json` 中的 SHA-256 指纹与当前 CA 一致（安装器执行 `certutil -A` 成功后写入）。

任一命中即视为已信任，因此 systemd 用户服务不依赖 `XDG_CONFIG_HOME`，也不需要 root。非 Linux 平台保持原有实现。

### 7.2 vendored OpenSSL

`server/Cargo.toml` 在 **Linux target** 下增加 `openssl-sys = { version = "0.9", features = ["vendored"] }`：

- 允许在 amd64 容器内交叉编译 arm64；
- 消除对目标系统 `libssl` 版本的依赖；
- 依赖按 `cfg(target_os = "linux")` 限定，macOS/Windows 继续使用各自的 TLS 栈，与下游插件按平台分别构建的方式一致；
- `Cargo.lock` 补全 `openssl-src`，全新检出可直接 `--locked` 构建，下游插件也直接使用该锁文件。

---

## 9. 桌面端审核设置与模型备注

### 9.1 审核设置持久化与实时生效（0.2.39）

- **配置**：`store::settings` 新增 `agent_review` / `auto_review` 两行（`AgentReviewConfig` / `AutoReviewConfig`），`ControlService` 提供读写并校验 Magpie 模式必须指定模型；控制 API 提供 `GET/PUT /__byok-api__/api/settings/agent-review`（附带引擎内置提示词 `default_instructions`）与 `GET/PUT /__byok-api__/api/settings/auto-review`。
- **启动注入**：`App::new` 读取配置后设置到 `CursorHarness`（代理路由、`request_context_parts` 分类器配置）与 `api::router_with_agent_review`（本地 Agent Review / Auto-Review 状态）。
- **实时生效**：`BugbotRegistry` 的配置改为 `Arc<RwLock<AgentReviewConfig>>`，与 `TransportRegistry` 共享；`CursorHarness::set_agent_review/set_auto_review` 同时更新代理与注册表状态，桌面端保存设置后无需重启。
- **模型解析**：Agent Review 与 Auto-Review Magpie 分类器依次识别插件模型 ID（`plugin:`）、内置模型 hash 与模型 id（桥接 catalogue id）；Agent Review 插件模型使用默认 200K 窗口与描述符 `maxOutputTokens` 计算预算。

### 9.2 模型备注可选

`normalize_model_input` 在 `tooltip_data` 为空时回退为 `display_name`（与 `store::legacy_config` 导入一致）。`model_hash` 原本不包含备注字段，因此已有模型的 hash、路由与统计不受影响；桌面端表单取消备注必填校验。

---

## 8. 测试

新增或调整的测试（均可通过 `cargo test -p cursor-server` 执行）：

| 模块 | 覆盖 |
|---|---|
| `api/cursor` | 后台完成结构与 header 兼容路径（由 integration tests 覆盖） |
| `bin/cursor-magpie-bridge` | 目录校验、顺序保留与选中模型默认哈希、重复/远程拒绝、原子替换保留旧目录、内存库 schema |
| `services/analytics` | djb2 与 6 个 gate 的哈希值、`nal_websocket_client` 双键关闭 |
| `services/model_catalog` | `LocalCatalogOnly` 不轮询上游、显示配置 wire 字段、合并降级、官方目录缓存（上游失败/5xx/429 复用、401/403 不读缓存、重启恢复、TTL、gzip 压缩帧） |
| `compile/context` | 紧凑渲染省略 schema、阈值边界、367 工具场景 |
| `compile/insert_messages` | 子代理 id 恢复、缺失拒绝、只有 TaskFinished 占用去重 |
| `conversation` | 完成通知重试不产生第二次模型请求、活跃流合并、重复完成结束自己的流 |
| `tools/.../render` | 同步 / 模型意图 / 客户端 background_reason 三种组合 |
| `model/projection`、`run/compaction` | 只保留最新 request-context、紧凑投影满足预算 |
| `checkpoint`、`tests/interrupt` | 完成状态回写、`request_context_override` 字段兼容、system root 字符串编码与旧数组解码 |
| `services/auto_review`、`tools`、`tests/auto_review` | 分类器配置/目标/上下文/结果映射、工具编码与派发、官方转发、本地端点、无内联上下文加载 |
| `store::settings`、`model::configuration` | 审核设置持久化/校验、空备注回退显示名称 |

`server/examples/magpie_smoke.rs` 是显式实时冒烟测试：`cargo run --example magpie_smoke -- <proxy-url> <model-hash>`，经本地 TLS 代理走 `BidiAppend` / `RunSSE` → Cursor → Magpie → 模型，并校验回复文本。

---

## 10. 改动边界

- 不修改 Cursor/Grok Build 安装包、登录与账号体系；
- 不接管 Tab 补全；
- 不实现 `RunInferenceRunRequest` 本地循环（显式关闭 gate）；
- 不改变 Magpie 网关的路由与计费；
- 桌面端、管理 API 与上游发布流程保留在仓库中，但不在本分支的重点维护范围内。

### 4.13 失效代后台完成通知门禁（issue #45，0.2.51）

- **现象**：旧 Run A 被取消（或新 generation 取代）后，客户端仍以无 parent headers 的独立 transport 派发 A 先前启动的后台 Shell/Task 的 `background_task_completion`。原实现将其作为独立 root Run 编译（`starts_turn=true`）并在无 active run 时经 `deliver` 入 pending、同 Run `take_pending` 折叠回 `initial_messages` 后启动全新模型循环，导致已取消任务继续执行旧计划（写文件/派发新工具），并在客户端表现为后台 turn 占用活跃 turn。
- **门禁**：`CancelAction`、同 transport 新 generation 替换、`ConversationRegistry::activate` 抢占前代时登记失效 `run_id`（内存 + `invalidated_generations` 迁移表；transport 断开/引擎退出不登记）；`evaluate_background_completion` 按 `tool_call_id` 回查发起代（`tool_round_calls → tool_rounds → runs`），逐项判定 `valid/stale/progress_only/duplicate/unknown_origin` 并过滤可执行项；stale 仅消费（记入去重表）不触发模型/工具；整批不可执行时以空 `TurnEndedUpdate` + 正常结束流返回并关闭 transport。覆盖 `route_local_append`（HTTP/2 与 BidiAppend 共用）早期评估与过滤、`spawn_run_request` 早检与并发 claim、`prepare` 后与 `activate` 前二次校验（`generation_gate` 原子化）、活跃流 `ConversationAction::BackgroundTaskCompletionAction`、内部 `WakeBackgroundCompletion`、`output::forward_background_completion` 兜底以及 `take_pending_eligible` 队列过滤/恢复。
- **诊断**：HTTP/2 `agent run stream opened/closed`（reason/frames/parent headers）与其他 message_type 帧记录；`background completion item verdict`（request_id、tool_call_id、verdict、origin_run_id/status）、`background completion evaluated`、`background completion consumed without execution`、`generation invalidated for background completions`；`model context prepared` 增加 `simulated_messages`、`user_message_ids`；pending 日志补 `pending_depth`。
- **验证**：`server/tests/resume_and_cancel.rs` 新增 3 项（stale 消费无模型/无工具 + 重发去重 + 新用户 turn 正常、progress-only ack、completed origin 正常唤醒对照）；隔离协议 harness 既有 7 场景 + 新增 D1–D6 在新引擎 default/lite 均 13/13，旧 0.2.49 对照 8/13；Grok Build 3.35.12 真机验证（正常后台完成 valid 唤醒、取消后旧代后台完成 stale 消费且客户端 ack 成功无重试、无 turnStarted mismatch）。

### 4.14 模型标识与显示名解耦（issue #11，0.2.52）

- **现象**：控制台热改模型显示名后，目录热更新重算 `model_hash`，Cursor 旧会话保存的选模标识（`AvailableModel.name`）失效，续聊报 `unknown model` 或回落到其他模型。
- **解耦**：`model_hash()` 只由路由身份 `request_url + model_id + api_key (+ openai_endpoint for OpenAI)` 计算；`display_name` / `tooltip_data` / `group_name` 不参与哈希。
- **兼容别名**：迁移 `0012_model_aliases.sql` 新增 `model_aliases(alias_hash, model_hash)`；`replace_bridge_models` 将旧公式哈希（`legacy_model_hash` 与旧库行标识）以及历史别名延续到新主标识下；`Store::model()` 支持按别名解析；`AvailableModels` 通过 `id_aliases` 携带本地模型别名；`update_model` 改造同路由旧行时保留原标识；删除模型时清理别名。
- **验证**：`model::configuration`、`store::models`、`services::model_catalog`、`bin/cursor-magpie-bridge` 新增对应单测；真实引擎目录改名后 `model_hash` 稳定且 `model_aliases` 累积旧哈希；0.2.51 旧库升级后旧哈希仍可解析。

### 4.15 官方模型目录超时与 HTTP/2 官方转发通道（issue #52，0.2.53）

- **现象**：开启官方模型共存后发送消息，约 90 秒后 Magpie 模型才收到请求；Windows 上官方模型在系统代理/企业 TLS 根证书环境反复重连，Magpie 与官方模型都可能不可用。
- **机制**：`AvailableModels`/`GetUsableModels` 先向上游请求官方目录，`forward_buffered` 与 reqwest 客户端均无超时，上游黑洞时等待系统 TCP 重试（约 90 秒）才回退缓存；HTTP/2 `/agent.v1.AgentService/Run` 官方模型请求交还 hudsucker（webpki roots、忽略系统代理），与 HTTP/1.1 的 reqwest（native-tls + system-proxy）行为不一致。
- **修复**：`CATALOG_UPSTREAM_TIMEOUT` 4 秒包裹官方目录请求并立即回退缓存/本地目录（记录 `Cursor catalog upstream timed out`）；所有出站 reqwest 客户端增加 10 秒 `connect_timeout`；`agent_stream` 通过 `CursorProxy` 的 reqwest 客户端流式转发官方 Run（启用 `http2`、native-tls、系统代理），不再交还 hudsucker；vendored hudsucker 的 rustls connector 优先使用系统信任库（`rustls-native-certs`），空库时才回退 webpki roots。
- **验证**：`model_catalog` 超时回退测试与 `agent_stream` 本地假上游流式转发测试通过；Windows 真机在挂起代理下 `AvailableModels` 4.04 秒返回 200 并回退本地目录。

### 4.16 模型显示名保留供应商与别名原样显示（issue #54，0.2.54）

- **现象**：多个供应商共用同名模型（如 `DeepSeek V4 Pro · 供应商A` 与 `DeepSeek V4 Pro · 供应商B`）时，Grok Build（Cursor）模型列表 / Settings → Models 只显示截断后的同名标签 `DeepSeek V4 Pro`，无法区分链路实际走到哪个供应商。
- **根因**：`bin/cursor-magpie-bridge.rs` 的 `short_name()` 按 ` · ` 切段只取第一段，把 Magpie 模型名（`magpie_label`，形如 `模型名 · 供应商`）的供应商后缀丢弃。截断原为规避上游 `"${name} · ${id}"` 拼出的三段长名。
- **修复**：默认显示名保留完整 `模型名 · 供应商` 标签，仅剥离末尾与模型 ID 相同的段（`Opus · routing group · group/opus` → `Opus · routing group`），空名回退 `id`；`BridgeModel` 新增 `alias` 字段，控制台自定义显示名（别名）以 `alias: true` 下发并原样显示，不追加供应商、不剥离任何段。
- **验证**：`bin/cursor-magpie-bridge` 新增两段标签保留、三段剥 ID、别名原样、同名不同供应商标签区分用例；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server --bin cursor-magpie-bridge` 通过。

### 4.17 native-tls 启用 ALPN 访问 HTTP/2-only 官方上游（issue #57，0.2.56）

- **现象**：0.3.13 / 引擎 0.2.55 开启官方模型共存后，官方模型（`grok-4.6`、`gemini-4-neon` 等）被路由到 `agentn.global.api5.cursor.sh` 时全部失败，`engine.log` 记录 `forwarding HTTP/2 Cursor Run` 后 `Cursor upstream HTTP/2 Run failed ... error sending request`，`UpdateConversationMetadata` 等请求同样 502；发往 `api2.cursor.sh` 的请求正常。
- **根因**：0.2.53 起官方模型 HTTP/2 `AgentService/Run` 与 `CursorProxy` 转发改经 `NetworkClients::cursor_client()`（reqwest + `use_native_tls()` + 系统代理）。`server/Cargo.toml` 的 reqwest 特性开启了 `http2` 与 `native-tls` 但缺少 `native-tls-alpn`；reqwest 0.12 中 native-tls 后端的 ALPN 全部受该特性门控（`async_impl/client.rs` 的 `request_alpns(&["h2", "http/1.1"])` 与 `connect.rs` 的 `negotiated_alpn() == b"h2" → negotiated_h2()`），未启用时客户端不发送 ALPN 也不会切换 h2，实际只能发 HTTP/1.1。`agentn.global.api5.cursor.sh` 是 HTTP/2-only 服务端（`api2.cursor.sh` 同时支持 HTTP/1.1 与 HTTP/2），因此必失败。
- **修复**：reqwest features 增加 `native-tls-alpn`（启用 `native-tls/alpn` 与 `hyper-tls/alpn`；native-tls 0.2.18 的 Schannel / Security Framework / OpenSSL 后端均实现 ALPN；不引入新依赖、不改 `Cargo.lock`）。native-tls 客户端通告 `h2, http/1.1` 并按协商结果切换 h2；不支持 h2 的上游与本地 HTTP 连接保持原行为。
- **验证**：`network::tests::native_tls_clients_advertise_h2_over_alpn` 捕获 `client_builder` 发出的 TLS ClientHello，断言 ALPN 列表含 `h2` 与 `http/1.1`（移除该特性时用例失败：`client did not advertise h2 ALPN: []`）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server` 全绿；Windows 真机验证见 CHANGELOG。

### 4.18 根消息 JSON 键序与旧根 Blob 迁移（issue #59，0.2.57）

- **现象**：在经桥接接管的会话中编辑已发送消息并重新提交，客户端报 `无法重新提交此消息：turn N is not in the model prompt`；与是否暂停无关，任意消息编辑重发都会失败。
- **根因**：Cursor 客户端编辑/回滚历史时按根消息 JSON 的字节前缀识别消息：`_be`（`molten/dist/engine/engine.cjs`）只把以 `{"role":"user"` 开头的根消息当作候选，并在其中搜索 JSON 转义的 `<user_query>\n{用户文本前 200 字}`，找不到即抛出该错误；`SP` 的 toolCallId 回滚替换（`{"role":"tool"` 前缀）与 `<user_info>` 路径重写（`{"role":"user"` 前缀）同样依赖 `role` 首位。引擎 `wire_message` 用 `serde_json::Map` 构造对象，但 `cursor-server` 目标构建未启用 `serde_json/preserve_order`（`Map = BTreeMap`；仅 tree-sitter 的 build-dependencies 启用了该特性，不参与目标依赖统一），键名按字母序输出为 `{"content":…,"id":…,"role":"user"}`，前缀检查恒为 false。
- **修复**：`encode.rs` 新增 `#[derive(Serialize)] struct WireMessage { role, content, id, providerOptions }`，`stable_messages` / `staged_tool_round` / `staged_final` 直接序列化该结构，字段顺序固定为 `role → content → id → providerOptions`；不启用全局 `serde_json/preserve_order`，避免既有 `bridge.db` 中 `payload_json` 键序变化触发 `put_message_tx` 的“同 id 不同内容”错误。
- **旧会话迁移**：`roots.rs::project_roots` 以 `BlobId::digest(wire_message)` 与既有根 id 比对，一致则复用、不一致（旧键序或 system prompt 变化）则重新 `persist` 并经 `SetBlobArgs` 下发；保留“stable history 不可缩短 / 本运行生成根不可变化”校验。升级后旧会话发送下一条消息时一次性迁移全部根 Blob；仅打开旧会话直接点编辑（不触发新 run）仍会失败一次，属客户端本地状态限制。
- **验证**：`messages/tests.rs` 新增 `root_messages_encode_role_first_and_match_client_history_edit`（system/user/assistant/tool 前缀与客户端 `<user_query>` needle 匹配）；`tests/root_encoding.rs` 新增两项集成测试（settled checkpoint 根 Blob 均以 `{"role":"` 开头；旧序根 Blob 在下一条消息后全部重编码、重新下发且保留原用户消息）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server` 全绿。

### 4.19 模型默认 Context / Effort 预设（issue #58，0.2.58）

- **需求**：模型 Context 档位与思考程度（Effort）需要按模型持久化的默认预设；插件/引擎更新、重启桥接后保留，不被模型目录重新生成的默认值覆盖；更新后不再支持的档位回退默认并给出提示。
- **机制**：控制台「模型显示名」卡片新增 Context 预设 / Effort 预设两列，保存到 `bridge-settings.json` 的 `modelPresets`；`applyModelPreferences` 为每个模型附加 `preset: {context, effort}`（空串表示显式清除）写入 `effective.json`。引擎 `BridgeModel` 解析 `preset` → `ModelConfigInput.preset_context/preset_effort`；迁移 `0013_model_presets.sql` 给 `model_configs` 增加两列；`replace_bridge_models` 对输入缺省的 preset 保留 DB 既有值（目录重建/旧插件/待机刷新不重置），空串清除、有值写入。
- **默认变体与回退**：`available_model()` 中合法预设（Context ∈ 标准 5 档或等于声明窗口数值；Effort ∈ 5 档）成为默认变体（`is_default_max_config` / `is_default_non_max_config` 与显示名后缀随之变化），新会话与未手动选择的客户端按预设发送；不支持的预设回退计算默认（Context → 声明窗口/200k，Effort → high）并 `warn` 告警（`model preset is not supported by the current catalogue`，字段 model_id/field/preset/fallback）。`ModelConfig::configure()` 请求未传 context/effort 时回退有效预设；请求显式参数仍优先（Cursor 客户端按模型哈希保存的手动偏好不被预设覆盖）。
- **验证**：`configuration.rs` / `model_catalog.rs` / `store/models.rs` / `bin` 新增单测；迁移历史测试覆盖 0013；`cargo test --locked -p cursor-server` 全绿（lib 291 + bin 14）；真机（Grok Build 3.36.4）验证控制台设置 Fable=200K/Medium 后新会话默认变体显示 Fable Medium 且请求 `effort="medium" context=200000`，Opus 手动偏好 200K/Medium 优先于控制台预设 1m/High，重启引擎保留预设，预设改为不支持的 128000 后引擎告警并回退 `context=1m`、控制台行内显示提示。

### 4.20 编辑重发状态锚点（issue #59 复测，0.2.59）

- **现象**：0.3.17（引擎 0.2.57）之后 Cursor 3.36.4 编辑重发恢复；但 Cursor 3.35.19 上新建对话发送消息 → Stop/完成后编辑重发仍报 `turn N is not in the model prompt`，且引擎日志无新的 RunRequest（错误在客户端本地抛出）。
- **根因**：3.35.19 的 `Rme()` 先读被编辑轮 `UserMessage.conversation_state_blob_id`（proto 字段 10）指向的历史状态，`turns` 前缀一致直接采用；为空才退回按 `{"role":"user"` 前缀 + `<user_query>\n{文本前 200 字}` 在 `rootPromptMessagesJson` 中匹配，且该备用路径不解析 32 字节 Blob 引用。daemon 只在官方本地 loop 路径写入 field 10（`stateBeforeMessageBlobId`），BYOK 引擎原样保存客户端 `UserMessage`（无 field 10），而 daemon 持久化的 root 全为 32 字节 Blob 引用（linear root 的 `promptPrefix`/`body`），备用路径必失败。
- **修复**：`turns.rs::ensure_turn` 在写入新 turn 的 `UserMessage` 前调用 `anchor_user_message_state`：字段为空时把 `CheckpointBuilder.base`（请求 `conversation_state`，本轮开始前状态）编码为 Blob，`BlobSynchronizer::persist` 经 `SetBlobArgs` 下发并写入 `conversation_state_blob_id`；锚点与 `UserMessage` Blob 附带 Blob edges（turns / root_prompt_messages_json / anchor）。新增 `warn_missing_state_anchor`：复用既有 turn（resume / 续写）时若其 `UserMessage` 缺 field 10 记录 warn 日志便于诊断。
- **边界**：升级前的旧 turn 无 field 10，3.35.x 下编辑旧消息仍会失败（需新建会话）；新消息均带锚点。
- **验证**：`tests/root_encoding.rs::user_message_anchors_pre_turn_state_for_history_edit_fast_path`（首轮锚点空 state；第二轮锚点 `turns == state.turns[..1]`、根消息与 pre-turn 一致、锚点 Blob 经 `SetBlobArgs` 下发）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server` 全绿（lib 291 + bin 14 + 集成测试全部通过）。

### 4.21 虚拟账号下本地 Computer Use 与账号切换接口（issue #56，0.2.60）

- **需求**：未登录真实 Cursor 账号的虚拟账号（`cursor@ai.com`）能使用本地 Computer Use（操作电脑）；控制台支持虚拟账号免登录、真实账号 / 虚拟账号切换及真实账号备份恢复。
- **本地 Statsig（`cursor/services/analytics.rs`）**：`local_response()` 在原有 6 个 gate 之上追加 `local_computer_use=true` 与 `local_computer_use_sidecar_manifest` 动态配置（字面名 + djb2 哈希键）：manifest URL 读取本机 `~/.cursor/computer-use-sidecar/installed.json` 的 `manifestUrl`（只接受 `https://downloads.cursor.com/computer-use-sidecar/` 前缀），`CURSOR_BRIDGE_COMPUTER_USE_MANIFEST_URL` 可覆盖；macOS 写 `darwin`，Windows 按架构写 `win32.{x64,arm64}`，其他平台不提供；没有 manifest 时 gate 保持关闭。`local_config()` 抽取为可复用函数。
- **账号注入（`local_app/account.rs`）**：`inject_if_missing_at` 同时写 `cursor.accessToken`=虚拟令牌（避免残留的真实明文令牌被客户端回填到 `cursorAuth/accessToken`）与 `workbench.experiments.statsigBootstrap`=本地 bootstrap（workbench `_initFromCachedBootstrap` 启动时同步加载，首次启动在扩展激活前即可读到 `local_computer_use` gate）。
- **账号管理接口（`local_app/account.rs` + `api/cursor/handlers.rs`）**：
  - `GET /__byok-api__/account`：`mode`（`virtual` / `real` / `signedOut`）、`email`、`legacyRealToken`（`cursor.accessToken` 是否残留真实令牌）、`hasBackup` / `backupEmail` / `backupSavedAt`。
  - `POST /__byok-api__/account/switch` `{ "mode": "virtual" | "real" }`：切虚拟账号前把 `cursorAuth/%`、`cursor.accessToken`、`workbench.experiments.statsigBootstrap` 备份到 `<data_dir>/account-backup.json`（0600；当前已是虚拟账号时不覆盖备份），写入 7 个虚拟账号字段 + `cursor.accessToken` + 本地 Statsig 缓存；`real` 从备份恢复全部原值并删除备份（无备份时删除虚拟字段回到未登录状态）。
- **验证**：`analytics.rs` 3 项、`account.rs` 6 项新单测；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server` 全绿（lib 300 + 集成测试）。真机（macOS，Cursor 3.36.4）：控制台 `GET /api/account` → `POST /api/account/switch {"mode":"virtual"}` → 重启客户端首次即 `local_computer_use gate on at activation`、sidecar `0.0.1030` 校验通过、`source="local"`；客户端将虚拟令牌加密为 `cursor-safe-storage:v1:`（347 字节），`cursor.accessToken` 保持虚拟令牌、无真实账号回写；切回 `real` 后恢复原密文（859）、原 JWT（413）与真实 Statsig 缓存，重启后 `source="upstream"`。

### 4.22 历史会话缺失 Blob 的引用边容错（issue #61，0.2.61）

- **现象**：恢复已有长会话并发送新消息时，Agent 中断并显示 Server error；引擎日志 `failed to build or publish Cursor checkpoint`，错误为 `(code: 787) FOREIGN KEY constraint failed`，同一会话重试 / resume 仍失败。客户端 `agentKv:blob:*` 仍可读取历史 Blob，但 Bridge `blobs` 表中没有。
- **机制**：0.2.59 的编辑锚点（4.20）把 `base`（请求 `conversation_state`）中全部历史 `turns` / `root_prompt_messages_json` 的 Blob ID 作为 `blob_edges` 子引用写入；`blob_edges` 的 `parent_blob_id` / `child_blob_id` 均外键引用 `blobs(blob_id)`。历史 turn 不经过 `hydrate_messages`（只拉取 root messages），本地缺失时第一条缺失 child 的边即触发 787，整个 checkpoint 发布失败。复用 turn 的 wrapper edges（`user_message` / `steps`）与 `step_blob_edges`（Read 图片 `data_blob_id`）同理。
- **修复（`store/cas.rs`）**：`Store::put_blob` 在事务内按 child 是否存在于本地 `blobs` 分组，只为存在的 child 写 `blob_edges`；缺失 child 的边跳过并输出聚合 `warn`（`parent_blob_id`、`skipped_edges`、`fields`、`first_child_blob_id`）。缺失历史 Blob 不主动回拉：checkpoint 只回传 ID 列表，引擎后续需要字节的路径（`hydrate_messages` 的 `get_with_retry`、`ensure_turn` 的 `sync.get`）已有按需 GET + SHA-256 校验 + 本地缓存。`put_blob_tx` 的 `blobs` / `blob_edges` 写入错误包装为 `Error::Store`，文案带表名与 `parent_blob_id` / `child_blob_id` / `field_name`。
- **边界**：不改变发给客户端的 checkpoint 内容（turns / roots / anchor state ID 原样保留）；只影响本地 `blob_edges` 辅助表（清理防误删用，缺失 child 本地本无数据）。
- **验证**：`store::cas` 单测 2 项 + `tests/root_encoding.rs::history_resume_with_missing_local_turn_blob_publishes_checkpoint`；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server` 全绿。

### 4.23 Fast 默认预设（0.2.62）

- **背景**：控制台「模型」卡片的 Fast 预设需要引擎将所选值作为模型默认变体的 Fast 开关，同时保留 Cursor 模型菜单里手动选择 Fast / 非 Fast 的客户端偏好。
- **目录**：`bin/cursor-magpie-bridge.rs` 解析 `effective.json` 的 `preset.fast`（缺失=保留已存值兼容旧插件，空串=清除，`"true"`/`"false"`=写入）；`model/configuration.rs` 的 `ModelConfigInput/ModelConfig` 增加 `preset_fast`，规范化为 `"true"`/`"false"`（兼容 `on`/`off`/`1`/`0`）。
- **默认变体（`cursor/services/model_catalog.rs`）**：合法 `preset_fast` 参与 `is_default_max_config` / `is_default_non_max_config` 判定（`fast == default_fast`）；非法值 warn 并回退 `false`。
- **请求解析（`cursor/compile/model.rs`、`model/configuration.rs`）**：`ModelSpec` 增加 `latency_explicit`，Cursor 请求显式携带 `fast` 参数（含 `fast=false`）时不被预设覆盖；未携带时 `ModelConfig::configure()` 才应用 `preset_fast`。
- **存储（`store/models.rs`、`migrations/0014_model_preset_fast.sql`）**：`model_configs` 增加 `preset_fast` 列；`replace_bridge_models` 目录重建时保留未携带的既有 Fast 预设、空串清除、有值写入。
- **验证**：`model_catalog` 默认变体与非法值回退用例、`configuration` 预设填充/请求优先用例、`compile/model.rs` 显式 fast 追踪用例、`bin` 目录透传/旧插件兼容用例、`store` 重建保留/清除/覆盖用例；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server` 全绿（lib 303 + bin 14 + 集成测试）。

### 4.24 后台完成重复投递收流补空 turnEnded（issue #45，0.2.63）

- **现象**：旧轮次后台工具完成通知重复投递时，引擎对 `duplicate` 判定直接关闭流；客户端（Grok Build 3.36.4 `@anysphere/agent-client`）只把收到 `interactionUpdate.turnEnded` 的流当正常完成，其他情况抛 `Stream ended without turnEnded — connection likely dropped mid-stream`（`isTransport: true`）并按传输错误指数退避重投，直到 5 分钟去重窗口（`BACKGROUND_COMPLETION_RETRY_WINDOW`）过期重新判 `stale` 才结束；重投期间宿主 wakeup turn 占住 turn 队列，前台追问被延迟（`host turnStarted event mismatched turnId`）。
- **根因**：0.2.51 只为 `stale`（`FinishConsumed`）补了空 `turn_ended(None)`；`FinishDuplicate`（`runtime.rs`）及 `spawn_run_request` 的「全已接受」「并发 claim 被拒」「有效完成并入活跃 run」「`StaleTarget`」收流分支都只 `RunFinished Success` / `finish_success`，不发 `turnEnded`。
- **修复（`cursor/conversation/runtime.rs`）**：`FinishDuplicate` 与 `FinishConsumed` 合并为同一收流分支，均先发空 `turn_ended(None)` 再 `finish_success`；`spawn_run_request` 的 all-accepted、并发 claim 被拒、并入活跃 run（活跃 run 不在本 transport 时）与 `StaleTarget` 统一改用 `finish_consumed_stream`（空 `turnEnded` + `RunFinished Success`）。`handlers.rs` 的 `only_duplicate` 判定与 `duplicate_completion` / `consumed_completion` trace 字段保持不变。
- **验证**：`tests/resume_and_cancel.rs`（duplicate resend 与二次重复投递均断言空 `turnEnded`）；`tests/conversation_delivery.rs`（并入活跃 run、重复完成用例断言自身流以空 `turnEnded` 收尾）；协议 harness（真实 TLS/HTTP2/Connect 帧）三轮投递 stale → duplicate → duplicate 每轮均 `turnEnded`、0 模型调用；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server` 全绿（28 套件 472 项通过）。

### 4.25 BootstrapStatsig 回退保留 Molten 门控与上游异常容错（issue #64，0.2.64）

- **现象**：Grok Build（Cursor）3.36.4 在 Molten 窗口下新建的 `host-native` 会话反复“消失”：窗口被切回内置 Agents Window，随后左下角亮起重启按钮，点击重启切回 Molten 后会话重新出现。`main.log` 交替出现 `molten_agents_window is on/off for the signed-in account` 与 `[AgentsWindowSwitch]` 重启提示；`engine.log` 同日出现 `Cursor Statsig bootstrap was invalid; using local bootstrap`（`unexpected end group tag` / `invalid wire type value: 6`）并跟随 `serving Cursor Statsig bootstrap source="local"`。
- **根因**：`BootstrapStatsig` 上游偶发返回 2xx 但响应体不是合法 protobuf（压缩体或边缘错误页），`patch_upstream` 解码失败 → `local_response()`；local bootstrap 的 `feature_gates` 只有本地固定 gate，缺账号级 `molten_agents_window`（djb2 `754718933`）与 `molten_agents_window_open_beta`（`2020266971`）——客户端按此把 `cursor.agentsWindow.gateMirror` 置为 `gate=false / openBeta=false`，窗口切回内置 Agents Window；下一次上游成功恢复 `true` 时触发 `[AgentsWindowSwitch] Offering a restart that moves the Agents Window to molten`（复用 `UpdateService` 的 `ready` 状态）。
- **修复（`cursor/services/analytics.rs`）**：
  - `decode_upstream_body`：按响应头 `Content-Encoding` / `Connect-Content-Encoding` 解压上游响应（gzip/x-gzip、deflate（zlib 优先，回退 raw）、br、zstd；逗号分隔多层编码逆序解压），解压后移除响应压缩头并重写 body；`server/Cargo.toml` 直接依赖 `brotli = "8"`、`zstd = "0.13"`（均已在 Cargo.lock 依赖树内，不新增编译单元）。
  - `bootstrap_statsig`：先缓冲请求体，上游 2xx 但 `patch_upstream` 失败时以相同 headers + body 重试上游一次，仍失败才回退 local；`patch_upstream` 解码 / JSON 失败错误信息附带 `response_summary`（`status`、`content-type`、`content-encoding`、`connect-content-encoding`、`body_len`、`body_prefix_hex`（前 24 字节））。
  - `GET /__byok-api__/runs`：返回 `{"active": N}`（`ConversationRegistry::active_run_count`，当前持有 transport 的 generation 数），供桥接判断客户端空闲后再修复 Agents Window daemon 的代理环境；`tests/conversation_delivery.rs::active_runs_endpoint_reports_running_generations` 断言执行中为 1、完成后为 0。
  - `GateMemory`（`statsig-gate-memory.json`）：`patch_upstream` 成功时读取上游 config 的两个 Molten gate 值（canonical 或 hashed 键均可）并在值变化时原子写入 `<data_dir>/statsig-gate-memory.json`；`local_config_at` 调用 `apply_remembered_molten_gates`，有缓存时以 canonical + hashed 双键 `set_gate`，无缓存时不注入（虚拟账号与首次启动保持原行为）；上游报告 `false` 时缓存同样更新，回退时保持关闭。
- **验证**：`analytics.rs` 单测（`gate_value_reads_canonical_and_hashed_entries`、`gate_memory_round_trips_and_applies_under_both_keys`、`gate_memory_skips_missing_values_and_ignores_corrupt_files`、`decodes_compressed_upstream_bodies`、`response_summary_reports_headers_and_body_prefix`，djb2 断言补 `754718933` / `2020266971`）；`tests/statsig_bootstrap.rs`（mock 上游：正常写入缓存、坏响应重试成功、连续坏响应回退保留 molten、gzip 响应解压、无缓存不注入、上游 false 覆盖缓存）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server` 全绿。

### 4.26 后台 Shell 完成提示语条件化与 Steer 追问顺序回归（issue #63，0.2.64）

- **现象**：长会话中后台 Shell 终止（SIGTERM/aborted）后，客户端发起 `background_task_completion` 新 Run，模型输出一条只解释后台命令终止的回复；前台模型的结论已回答生成期间追加的两条 Steer 追问（U1、U2），但界面自上而下显示为「结论 → 后台命令结束卡片 → U1 → U2 → 多余回复」。
- **根因**：`compile/insert_messages.rs` 的 `SHELL_FOLLOW_UP` 固定要求 “Briefly inform the user about the task result”，与 `<system_notification>` 的 “If you were already aware, ignore this notification” 冲突；对纯 Shell 完成（success / aborted / error）都无条件拼上该 `<user_query>`，模型因此总被要求额外回一条。排序方面，`output.rs` 对每条注入依次发 `context_injection_state(queued) → delivered → user_message_appended`，A 的模型上下文末尾为 U1、U2（trailing），B 的上下文为 A 结论 + `runtime:background-completed`，checkpoint turns 为 `[A turn, B simulated turn]`——引擎侧顺序与协议一致；UI 错位来自客户端对 `userMessageAppended` / checkpoint 的渲染（`_appendUserMessageToHandle` 末尾插入等），官方转发路径的同一提示冲突亦为客户端自有文本。
- **修复（`cursor/compile/insert_messages.rs`）**：
  - `SHELL_FOLLOW_UP` 改为条件式：“Only notify the user about the background shell task result if it changes your conclusions, unblocks further work, or requires user action. If the task ended as expected without affecting the conversation, do not reply to this notification and do not restate the result. Perform any follow-up actions the result requires.”；
  - 新增 `SHELL_FOLLOW_UP_FAILED`：任一完成的 Shell 任务 `status=error` 时仍明确要求告知失败并跟进（“The background shell task failed. Briefly inform the user about the failure and perform any follow-up actions (if needed).”）；`project()` 按状态选择文案，混合 Shell + Subagent 完成时组合「Shell 文案 + 原 `FOLLOW_UP`」；`<system_notification>` 文本与 `reason=TaskProgress/Reparented` 的去重路径不变。
- **验证**：`insert_messages.rs` 新增 `shell_completion_only_notifies_when_the_result_matters`、`mixed_shell_and_subagent_completion_keeps_both_prompts`；`tests/conversation_delivery.rs` 更新 `SHELL_FOLLOW_UP` 常量与断言，新增 `failed_background_shell_completion_still_asks_to_inform_the_user` 与 `steer_followups_then_background_shell_completion_keeps_order`（A 两次 InjectContext 注入 + 完成 + B Shell aborted 完成：断言 queued/delivered/appended 顺序、A 第 3 次模型上下文末两项为 U1/U2、B 上下文 U1 < U2 < 结论 < `runtime:background-completed` 且 runtime 在末尾、B 文案为条件式不含 “Briefly inform”、checkpoint turns = `[A turn, B simulated turn]`）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server` 全绿。

### 4.27 按 Run 导出诊断接口与测试夹具（issue #62 批次 1，0.2.65）

- **需求**：issue #62 希望支持「按 Run ID 一键导出的脱敏时间线」，用于定位会话中断、重复执行与工具结果未知等问题；桥接侧只负责聚合与脱敏，引擎提供只读的 Run 聚合数据。
- **接口（`api/cursor/handlers.rs`）**：新增只读 `GET /__byok-api__/runs/{run_id}`，经 `TransportRegistry::store()` 调用 `Store::run_report`；未知 Run 复用 `Error::RunNotFound` 返回 404 `not_found`；响应 `{"ok":true,"report":{...}}`。
- **存储（`store/runs.rs`）**：`Store::run_report(run_id)` 返回 `run`（`runs` 行：run_id、conversation_id、cursor_request_id、父 Run、run_kind/subagent_kind、status、provider_call_index、base/head checkpoint、失败分类/摘要与时间戳）、`invalidated`（`invalidated_generations`）、按 `provider_call_index` 排序的 `llm_calls`（复用 `llm_calls.rs::summary_from_row`；最多 500 条，超出标 `llm_calls_truncated`）、`tool_rounds` 与调用摘要（最多 200 条，只含 `call_index`/`call_id`/`name`/`status`/`has_result`/`result_is_error`/`has_argument_error`/`completed_at_ms`）、按 `cursor_request_id` 关联的 `cursor_trace`。**不返回**请求/响应正文、`arguments_json`、`result_content` 与 `assistant_json`，供桥接直接对外分享；默认库与轻量内存库（`Store::connect_lite`）共用同一查询。
- **测试夹具**：`tests/support/fake_provider.rs` 新增 `push_delayed`（整段延迟）与 `push_paced`（逐事件间隔），供后续性能基线与故障注入使用；新增 `tests/support/write_counter.rs`（唯一编号模拟写入计数，`assert_once` / `assert_all_once`）；`tests/harness_support.rs` 冒烟验证夹具。
- **验证**：新增 `tests/run_report.rs`（3 项：聚合字段与正文省略、HTTP 200/404、lite 内存库）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test -p cursor-server` 全绿（489 项）。

### 4.28 取消时不再派发审批等待后返回的工具（issue #62 批次 2，0.2.66）

- **现象**：Auto-Review 分类器挂起时发送 CancelAction，run 以 `canceled` 结束，但分类器超时后的 fail-closed 手动审批结果仍通过 `ExecServerMessage` 派发给客户端（可能执行已取消的旧操作）。
- **修复**：`run/handle.rs` 新增 `RunHandle::cancellation_token()`；`cursor/tools/mod.rs` 的 `ToolDispatcher::start_batch` 增加 `cancelled: &(dyn Fn() -> bool + Send + Sync)`，在工具循环入口及 `review_call` 返回后检查取消，已取消则停止派发；`cursor/conversation/output.rs` 在派发工具批次前传入 run 取消令牌。分类器等待本身仍按其 deadline 结束（未改 classify 的取消语义）。
- **测试**：`tests/auto_review.rs::cancel_while_the_auto_review_classifier_is_pending_stops_without_dispatching_tools`；批次 2 另新增 A1/A3/A4/B1/B2/B3/B5/B6/C3/C4 回归用例与 `assert_database_integrity`（共 14 项，引擎 503 项全绿）。

### 4.29 测试用回环官方上游与夜间注入/长稳测试（issue #62 批次 3，0.2.67）

- **动机**：issue #62 要求「官方直连 / 官方透传 / BYOK」三对照在真实引擎上可重复运行，并要求夜间覆盖 429/5xx、无首包、仅心跳、半途断流、多窗口并发与长会话恢复。
- **测试上游覆盖**：`bin/cursor-magpie-bridge.rs` 读取 `CURSOR_BRIDGE_OFFICIAL_UPSTREAM`，仅接受 `http://` 回环（`127.0.0.1` / `localhost` / `[::1]`）且无用户名、密码、query、fragment 的基础地址；非回环或非法地址在引擎启动前报错退出。`CursorHarness::set_official_upstream`（`local_app/mod.rs`）把同一覆盖传给本地路由与 MITM 代理构造的 `CursorProxy`（生产未设置时仍固定 `https://api2.cursor.sh`）。命中时输出 warn 日志 `CURSOR_BRIDGE_OFFICIAL_UPSTREAM redirects official forwarding to a loopback test upstream`。
- **测试夹具**：`tests/support/mock_provider.rs`（本地 HTTP/SSE 模拟上游：可脚本化状态码、延迟、SSE 注释心跳、逐条事件、usage/done、中途断流，记录请求路径/查询/头/正文，`Stall` 用于无首包）；`tests/support/nightly.rs`（真实 `ProviderRouter` 装配、`/__byok-api__/runs` 探测、Connect 协议 Run 辅助、`NIGHTLY_REPORT_DIR`/`target/nightly-reports` JSON 报告写入）。
- **测试**：
  - `tests/three_way.rs::three_paths_report_comparable_metrics`（C1/C5）：同一探针组跑三路径——官方直连、官方透传（`router_with_upstream`，校验方法/路径/查询/头/正文与 429 透传）、BYOK（真实 HTTP + Connect RunSSE）；记录注入延迟 vs 透传额外耗时、BYOK 工具清单（含 Shell/Read/Task）、401 错误分类、实际 HTTP 版本，写 `three-way.json`。
  - `tests/fault_matrix.rs`（C3/C4）：快速用例 5 项——401/403/404/422 快速失败不重试、无首包在请求 deadline 内超时且无 ttfr/ttfb、仅心跳被空闲看门狗收束且无内容事件、心跳不计入 `ttfr_ms`/`ttft_ms`、仅 usage/done 不产生有效响应；`#[ignore]` 3 项——408/429/500/502/503 各重试一次成功、持续 503 止于 9 次尝试（1+8、5s 退避）、中途断流保留部分输出并重试一次（写 `fault-matrix-*.json`）。
  - `tests/multi_window.rs`（A5/A8）：两窗口同会话 steer→steer→cancel→新窗口重发，编号消息在最终历史各恰一次、取消终态 `canceled`；父 Run（子代理完成启动）+ 后台 Shell 完成 + 兄弟会话交错，归属不串、runtime 完成消息各一次、`/__byok-api__/runs` 峰值 2 与归零（写 `multi-window-*.json`）。
  - `tests/long_session.rs`（B1/B2/B3/B5，`#[ignore = "nightly long"]`）：两轮自动压缩跨 Store 重开且摘要链保留；双图根 + 自动压缩 + 重开（摘要可见、blob 哈希一致可读、无 KV GET）；pending 工具轮跨两次 Store 重开后续聊。
  - `store/migrations.rs::interrupted_upgrades_at_every_late_stage_keep_rows_and_reject_newer_schemas`（B6，`#[ignore]`）：在迁移 8–13 各阶段中断后完成升级并保留 100 条消息与检查点，外键/quick_check 通过；新版本库（999）打开被拒绝并给出可读错误。
- **夜间流水线**：新增 `.github/workflows/nightly.yml`（每日 `cron` + `workflow_dispatch`，`ubuntu-22.04` 与 `macos-15-intel`）：常规 `cargo test -p cursor-server` + `-- --ignored` 长版，写入 step summary 并上传日志与 `target/nightly-reports/*.json`。
- **验证**：`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test -p cursor-server`（512 项通过）、`cargo test -p cursor-server -- --ignored`（7 项长版通过）。

### 4.30 多条 reasoning 签名历史消息兼容与 MCP 工具归一化去重（issue #66 / #65，0.2.68）

- **现象（issue #66）**：包含 Cursor 官方模型历史消息的旧会话切到任意 Magpie BYOK 模型续聊时，请求在 checkpoint 恢复准备阶段失败（`failed to decode Cursor historical root message ... decode_failed error=Cursor assistant has multiple reasoning signatures`），上游模型一次都不会被调用，客户端重试 4 次后报 `The server failed 4 times`。
- **根因（issue #66）**：官方 Anthropic 模型（如 `claude-opus-5-5-high-fast`）的单条 assistant 历史消息可能包含多个带独立不透明 `signature` 的 `reasoning` 块（如 `thinking` + `narration`）；`checkpoint/messages/decode.rs::decode_assistant` 假设单条消息最多一个签名，遇到第二个直接返回协议错误。
- **修复（issue #66，`checkpoint/messages/decode.rs`）**：新增 `merge_replay_signature`：多个 `cursor_opaque` 官方签名保留首个并跳过其余（`debug` 日志 `skipping additional Cursor reasoning signature`）；单个 BYOK replay envelope（`cursor-byok:v1:`）替换此前的官方不透明签名；同一消息出现多个 BYOK envelope 仍返回协议错误 `Cursor assistant has multiple reasoning signatures`；`thinking` 仍拼接所有 reasoning 块的文本。
- **现象（issue #65）**：Cursor CLI / Kettu 会话启用任意 MCP server 时请求在准备阶段失败：`protocol error: duplicate MCP tool name after normalization: ...`，MCP 与 Kettu 工具整轮不可用。
- **根因（issue #65）**：Cursor CLI 会把同一批 MCP 工具同时发送在 `AgentRunRequest.mcp_tools` 与 `RequestContext.tools` 中；`compile/context.rs::dynamic_mcp` 对 `direct.chain(contextual)` 逐项插入并在归一化名称重复时返回协议错误；不同原始名归一化碰撞（`.`/`/` 等转为 `_`）也会触发同一失败。
- **修复（issue #65，`compile/context.rs`）**：按归一化名称先去重，保留先出现的定义（`request.mcp_tools` 优先，重复项在解析 schema 前跳过）；原始名称不同但归一化碰撞时 `warn`（`normalized` / `selected` / `skipped`）并保留第一个；空名称与缺失 `input_schema` 校验保持不变。
- **验证**：`checkpoint/messages/tests.rs` 新增 4 项（issue #66 双签名 + tool-call 解码、双签名拼接 thinking 并往返编码、多个 BYOK envelope 仍拒绝、BYOK envelope 优先于 opaque）；`compile/context.rs` 新增 4 项（request/context 重复工具去重、归一化碰撞保留首个、重复项缺 schema 不报错、唯一工具缺 schema 仍拒绝）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test -p cursor-server` 全绿。

### 4.31 BootstrapStatsig Connect-JSON 兼容与回退编码对齐（issue #64 跟进，0.2.69）

- **现象**：升级到 0.3.29+ 后 Molten 窗口仍偶发被踢回内置 Agents Window。`engine.log` 反复出现 `Cursor Statsig bootstrap was invalid`（重试一次后 `using local bootstrap`）：`status=200 OK content_type=application/json content_encoding=- body_len≈1192534 body_prefix_hex=7b22636f6e666967223a227b5c22666561747572655f6761`（`{"config":"{\"feature_ga`）。`statsig-gate-memory.json` 在纯 Molten 运行期间从未生成；上游短暂不可达（`error sending request`）同样回退 local 丢 molten gates。
- **根因**：Molten Agents Window 以 Connect-JSON（`Content-Type: application/json`）请求 `BootstrapStatsig`，上游按同编码返回 `{"config":"<转义 Statsig config>","generatedAtMs":…}`；`analytics.rs::patch_upstream` 只按 protobuf 解码（`unary_payload` + `BootstrapStatsigResponse::decode`），对合法 JSON 响应必然失败 → 重试后回退 `local_response()`；`remember_molten_gates` 只在 proto 成功路径调用，JSON 响应永远写不进 gate memory；`local_response` 又固定返回 `application/proto`，与 JSON 请求编码不匹配。
- **修复（`cursor/services/analytics.rs`）**：
  - `uses_json_encoding`：按 `Content-Type` 媒体类型（忽略参数，大小写不敏感）识别 `application/json` 与 `application/connect+json`；请求侧决定回退响应编码，响应侧决定补丁路径。
  - `patch_upstream` 按响应编码分派 `patch_proto_upstream`（原逻辑）与 `patch_json_upstream`：解析外层 JSON object 的 `config` 字符串 → `patch_statsig_config`（6 个固定 gate 补丁 + `remember_molten_gates` + `log_gates("upstream")`）→ 写回 `config` 并保留外层其它字段（如 `generatedAtMs`）→ 序列化（Connect envelope 已解帧则重新封装）；解压过的响应移除 `content-encoding` / `connect-content-encoding`；失败信息带 `response_summary`，沿用重试一次 → 回退 local。JSON 上游响应同样写入 `statsig-gate-memory.json`。
  - `local_response(wants_json)`：JSON 请求返回 `Content-Type: application/json` 与 `{"config":"…","generatedAtMs":"<ms>"}`（proto3 JSON 的 `uint64` 为字符串）；proto 请求保持 `application/proto`；所有回退路径（读取请求体失败、上游拒绝、上游不可达、解码失败）都传入请求编码并读取记忆的 molten gates。
- **验证**：`analytics.rs` 新增 `recognizes_connect_json_content_types`、`patches_connect_json_bootstrap_and_remembers_molten_gates`、`patches_framed_connect_json_bootstrap`、`rejects_invalid_connect_json_bootstrap`、`local_response_matches_request_encoding`；`tests/statsig_bootstrap.rs` 新增 `connect_json_bootstrap_is_patched_and_remembers_molten_gates`（JSON 上游成功写记忆、gzip JSON、molten=false 覆盖）、`connect_json_local_fallback_keeps_encoding_and_molten_gates`（连续坏响应 JSON 回退保留记忆）、`unreachable_upstream_falls_back_in_request_encoding`（上游不可达时 JSON/proto 各自编码回退并保留记忆）；`cargo fmt --all -- --check`、`cargo clippy -p cursor-server --all-targets -- -D warnings`、`cargo test --locked -p cursor-server` 全绿（528 passed / 0 failed / 7 ignored）。
