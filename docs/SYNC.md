# 同步约定

本文定义三个仓库之间的分工与同步流程。核心原则：**归档基准只读，改动落在增强仓库，插件补丁从增强仓库导出**。

## 一、三个角色

| 角色 | 位置 | 权限 | 职责 |
|---|---|---|---|
| 归档基准 | `/Users/chenkangxi/Code/tools/cursor-byok` | **只读** | 上游 `leookun/cursor-byok` 归档后的最终版本（HEAD `31e9f5c`，含 `v1.0.1` 及其后的外部 API 功能）；所有差异比较的基准 |
| 增强仓库 | `/Users/chenkangxi/Code/tools/cursor-byok-enhanced`（`kingchen95272025/cursor-byok-enhanced`） | 可写 | 引擎改动的唯一落点；保留上游完整历史，增强提交位于 `31e9f5c` 之后 |
| 插件仓库 | `/Users/chenkangxi/Code/tools/magpie-agent-cursor-bridge-enhanced` | 可写 | 消费方：随包二进制、`source.patch` / `source-linux.patch`、安装与守护 |

基线信息：

- 上游 tag：`v1.0.1` → `2068ab20513288e6a0289d33febe872a30608610`
- 归档 HEAD：`31e9f5cbc98a7d28cffcb5efbb9323cd3e143354`（比 `v1.0.1` 多个上游功能提交，插件构建脚本仍固定克隆 `v1.0.1`）
- 增强引擎版本：`0.2.23`（与插件 `integrity.json` 的 `engineVersion` 对齐）

> 注意：归档 HEAD 与 `v1.0.1` 之间是上游自己的“外部 API”功能，不属于本分支的增强。增强差异一律以归档 HEAD `31e9f5c` 为基准导出。

## 二、修改引擎的标准流程

### 1. 在增强仓库工作

```sh
cd /Users/chenkangxi/Code/tools/cursor-byok-enhanced
git switch -c feat/<topic>
# 修改 server/ 或 protocols/
cargo fmt --all
cargo clippy -p cursor-server --all-targets -- -D warnings
cargo test -p cursor-server
```

要求：

- 不改归档目录；
- 不直接改二进制或插件中的补丁文本；
- 新行为尽量配测试；协议兼容类改动在 `docs/ENGINE-CHANGES.md` 补一条“现象 → 机制”。

### 2. 需要升版本时

引擎版本出现在以下位置，必须一致：

| 位置 | 说明 |
|---|---|
| `server/src/bin/cursor-magpie-bridge.rs` | `--version` 输出、Usage 文本、模型请求 `User-Agent` |
| 插件 `integrity.json` | `engineVersion`；未随包重建的平台用 `platformEngineVersions` 单独固定 |
| 插件 `package.json` / `version.js` | 插件自身版本，与引擎版本可不同 |
| 插件 `CHANGELOG.md` | 记录引擎版本与随包平台 |

### 3. 导出插件补丁

插件构建仍执行“克隆 `v1.0.1` → 应用 `source.patch` → 应用 `source-linux.patch`”，因此补丁必须保持两段式：

```sh
cd /Users/chenkangxi/Code/tools/cursor-byok-enhanced
PLUGIN=/Users/chenkangxi/Code/tools/magpie-agent-cursor-bridge-enhanced
BASE=31e9f5cbc98a7d28cffcb5efbb9323cd3e143354

# 主补丁：协议、服务端、示例（不含 Linux 专属部分）
git diff "$BASE"..HEAD -- protocols server \
  ':!server/Cargo.toml' \
  ':!server/src/local_app/ca/mod.rs' > "$PLUGIN/source.patch"

# Linux 补丁：证书信任判定 + vendored OpenSSL + 锁文件
git diff "$BASE"..HEAD -- \
  Cargo.lock server/Cargo.toml server/src/local_app/ca/mod.rs \
  > "$PLUGIN/source-linux.patch"
```

说明：

- 文档（`README*`、`docs/`、`UPSTREAM.md`、`CHANGELOG.md`）不进入补丁；
- `Cargo.lock` 只随 Linux 补丁导出，因为它只为 vendored OpenSSL 服务；
- 当前 `server/Cargo.toml` 的差异也全部是 Linux 相关（`cfg(target_os = "linux")` 下的 openssl-sys）。若未来新增通用依赖，`Cargo.toml` 需要按 hunk 拆分，不能整文件塞进 Linux 补丁；
- 本仓库包含一次 rustfmt 与一次 clippy 修复提交，导出时一并进入补丁，保证插件侧源码同样 fmt/clippy 干净。

### 4. 在干净检出上验证补丁

```sh
rm -rf /tmp/verify-byok
git clone --branch v1.0.1 --depth 1 https://github.com/leookun/cursor-byok.git /tmp/verify-byok
git -C /tmp/verify-byok apply --check "$PLUGIN/source.patch"
git -C /tmp/verify-byok apply "$PLUGIN/source.patch"
git -C /tmp/verify-byok apply --check "$PLUGIN/source-linux.patch"
```

若增强改动触碰了 `v1.0.1` 与归档 HEAD 之间上游改过的文件，先 `git apply` 到 `v1.0.1` 验证并调整上下文；本仓库现有改动与上游外部 API 文件不重叠，可以直接应用。

随后按插件仓库的构建流程重建各平台引擎、更新 `integrity.json` 摘要；插件 CI 还会校验两枚补丁能依次应用。

### 5. 推送与发布

```sh
cd /Users/chenkangxi/Code/tools/cursor-byok-enhanced
git push origin main
```

插件侧提交补丁、控制台与版本变更后，按插件仓库的发版流程发布。两个仓库的 README 与 `THIRD_PARTY_NOTICES.md` 保持相互引用。

## 三、版本与兼容矩阵

| 引擎版本 | 插件版本 | 主要内容 |
|---|---|---|
| `0.2.23` | `0.2.64` | 本仓库首次同步：上行双编码、3.27/3.33 兼容、后台子代理完成链路、MCP 紧凑目录、轻量模式、Linux 信任与 vendored OpenSSL |

更早的插件版本与引擎版本对应关系见插件仓库的 `CHANGELOG.md`。引擎版本只在原生源码变化时提升；仅 JS 层变化时插件版本提升、`engineVersion` 保持不变。

## 四、禁止事项

- 不在归档目录 `/Users/chenkangxi/Code/tools/cursor-byok` 中修改、提交或变基；
- 不手工编辑 `source.patch` / `source-linux.patch`（它们是从本仓库导出的产物）；
- 不提交 `target/`、构建临时目录或平台二进制；
- 不把插件的私有机密（网关 Key、真实连接文件）写入本仓库。
