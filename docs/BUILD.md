# 构建与运行

本文覆盖独立运行（桌面应用与无头模式）以及下游插件引擎的构建、测试、证书信任与常见故障。仓库包含上游桌面端（`apps/desktop`）与完整 workspace；无头构建只需要 `cursor-server` 包。

## 一、依赖

| 依赖 | 用途 |
|---|---|
| Rust stable（rustup） | 编译引擎；CI 使用 stable |
| Git | 获取源码 |
| CMake、Perl（随构建环境） | `aws-lc-sys` 与 vendored OpenSSL 的构建脚本 |
| mingw-w64（可选） | 在 macOS 上交叉编译 Windows x64 |
| Docker（可选） | 在 macOS / Linux 上构建 Linux x64 + arm64 |
| Python 3（可选） | 插件仓库的二进制摘要脚本，引擎构建本身不需要 |

Linux 上构建整个 workspace 还需要 `libwebkit2gtk-4.1-dev` 等桌面依赖；仅构建 `-p cursor-server` 时通常不需要，但 Cargo 仍会解析 workspace。

## 二、原生构建

### macOS Apple Silicon

```sh
cargo build --locked --release -p cursor-server --bin cursor-magpie-bridge
# target/release/cursor-magpie-bridge
```

### Linux（目标发行版上构建）

```sh
cargo build --locked --release -p cursor-server --bin cursor-magpie-bridge
```

在目标发行版上构建可以获得与该系统一致的 glibc 基线。Debian/Ubuntu 需要 `build-essential`、`pkg-config`、`cmake`、`perl`；其余依赖由 Cargo 获取。本仓库已补全 `openssl-src` 锁文件，可直接使用 `--locked`；只有新增或修改依赖时才需要先运行 `cargo metadata --format-version 1` 重新解析。

### 桌面应用（独立使用）

```sh
npm --prefix apps/desktop ci
npm --prefix apps/desktop run check    # TypeScript / 前端检查
make build-desktop                     # 生成桌面安装包
make dev-desktop                       # 开发模式
```

桌面端由 Tauri 构建，Linux 需要 `libwebkit2gtk-4.1-dev`、`libayatana-appindicator3-dev`、`librsvg2-dev`、`patchelf` 等依赖；macOS/Windows 使用各自平台的工具链。

## 三、交叉编译

### macOS Intel（在 Apple Silicon 上）

```sh
rustup target add x86_64-apple-darwin
CMAKE_OSX_ARCHITECTURES=x86_64 \
CARGO_BUILD_JOBS=2 \
cargo build --locked --release --target x86_64-apple-darwin \
  -p cursor-server --bin cursor-magpie-bridge
# target/x86_64-apple-darwin/release/cursor-magpie-bridge
```

`aws-lc-sys` 经由 CMake 构建，宿主与目标架构不同时需要显式传入 `CMAKE_OSX_ARCHITECTURES`。Intel 产物不会自动签名，分发前可执行 `codesign --force --sign -`。

### Windows x64（在 macOS 上）

```sh
brew install mingw-w64
rustup target add x86_64-pc-windows-gnu

CC_x86_64_pc_windows_gnu=x86_64-w64-mingw32-gcc \
AR_x86_64_pc_windows_gnu=x86_64-w64-mingw32-ar \
CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER=x86_64-w64-mingw32-gcc \
CARGO_BUILD_JOBS=2 \
cargo build --locked --release --target x86_64-pc-windows-gnu \
  -p cursor-server --bin cursor-magpie-bridge
# target/x86_64-pc-windows-gnu/release/cursor-magpie-bridge.exe
```

产物只依赖系统 DLL，不需要随包携带 mingw 运行时。

### Linux x64 / arm64（Docker 交叉）

本仓库在 Linux target 下使用 vendored OpenSSL，因此可以在 amd64 容器中交叉编译 arm64（需要 Debian 源与 `static.rust-lang.org` 可达）：

```sh
# 以 rust:1-bookworm 为例，x64 原生编译、arm64 交叉编译
docker run --rm -v "$PWD:/work" -w /work rust:1-bookworm bash -c '
  apt-get update && apt-get install -y --no-install-recommends \
    build-essential pkg-config cmake perl gcc-aarch64-linux-gnu
  rustup target add aarch64-unknown-linux-gnu
  CARGO_TARGET_DIR=/work/target \
    cargo build --locked --release --target aarch64-unknown-linux-gnu \
      -p cursor-server --bin cursor-magpie-bridge
'
```

在 Apple Silicon 上构建 `linux/amd64` 时建议启用 Rosetta，否则会走 QEMU 模拟，耗时显著增加。

## 四、测试与静态检查

```sh
cargo fmt --all -- --check
cargo clippy -p cursor-server --all-targets -- -D warnings
cargo test -p cursor-server
```

- 上游 CI 对整个 workspace 执行 `cargo fmt --check`、`cargo clippy --workspace --all-targets -D warnings` 与 `cargo test --workspace --all-targets`；
- 桌面端（`cargo clippy --package cursor-byok-desktop`）在 macOS/Windows 的 CI 中单独检查；
- 新增测试覆盖见 [ENGINE-CHANGES.md](./ENGINE-CHANGES.md#8-测试)。

显式实时冒烟（需要可用的 Magpie 网关与模型，会实际发起一次模型请求）：

```sh
cargo run --example magpie_smoke -- http://127.0.0.1:<proxy-port> <model-hash>
```

## 五、证书信任

引擎启动代理前要求 CA 已受信任；`--init-ca` 只创建 CA，不修改系统信任。由插件托管时，插件安装器会自动完成以下步骤；独立使用时需要手动处理。

### macOS

引擎检查 `login.keychain-db` 与 `/Library/Keychains/System.keychain` 中的证书指纹：

```sh
# 用户钥匙串（通常足够，无需 root）
security add-trusted-cert -r trustRoot -k "$HOME/Library/Keychains/login.keychain-db" \
  "$CURSOR_BYOK_DATA_DIR/ca/ca.crt"
```

### Windows

引擎只把 **LocalMachine Root** 中的证书视为已信任，需要一次管理员权限：

```powershell
certutil -addstore -f Root "$env:CURSOR_BYOK_DATA_DIR\ca\ca.crt"
```

### Linux

按以下任一信号判定（无需 root）：

1. 系统锚点文件内容与 CA 一致（已运行 `update-ca-certificates`）；
2. Cursor 的 `argv.json` 中 `certificate-authority` 指向该 CA：
   - `$XDG_CONFIG_HOME/Cursor/argv.json`
   - 或 `~/.config/Cursor/argv.json`
3. `$CURSOR_BYOK_DATA_DIR/ca/trusted.json` 中的 `sha256` 与 CA 指纹一致（安装器在 `certutil -A` 成功后写入）。

## 六、运行

```sh
export CURSOR_BYOK_DATA_DIR="/absolute/data/dir"   # 必填、绝对路径
./cursor-magpie-bridge --init-ca                   # 仅首次
./cursor-magpie-bridge "/absolute/path/connection.json"
```

就绪事件示例：

```json
{"event":"ready","proxy":"http://127.0.0.1:49152","backend":"http://127.0.0.1:49153","models":2,"mode":"default"}
```

注意事项：

- stdout 只输出 `ready` / `catalogue` JSON 事件，日志写 stderr；
- stdin 关闭、`SIGTERM`、`Ctrl-C` 都会触发优雅退出；
- 代理端口会尽量复用上次端口；被占用时回退随机端口；
- 连接文件每 2 秒检查一次，非法内容不会覆盖上一份完整目录。

## 七、故障排查

| 现象 | 原因 | 处理 |
|---|---|---|
| `cannot update the lock file ... because --locked was passed` | 新增依赖后锁文件未解析 | `cargo metadata --format-version 1` 解析一次，提交 `Cargo.lock` |
| `bridge requires an already trusted CA` | CA 尚未被信任 | 按第五节安装信任；`--init-ca` 本身不会安装 |
| `CURSOR_BYOK_DATA_DIR is required` / `must be absolute` | 数据目录缺失或为相对路径 | 设置绝对路径 |
| Cursor 菜单只有 Magpie 模型 | 默认 `LocalCatalogOnly` 行为 | 需要官方模型时设置 `CURSOR_BRIDGE_OFFICIAL_MODELS=1` |
| 模型请求失败但引擎无响应 | 网关不是回环地址或连接文件字段缺失 | 检查 `gateway`、`key`、`model`、`models[].id` |
| 引擎退出后 Cursor 仍指向旧代理 | 代理端口被复用/回退 | 由插件托管时，插件会在下次启动时重新写入代理；独立使用时手动更新 `http.proxy` |
| 子代理一直显示运行中 | 客户端未派发完成通知 | 检查 Statsig gate 日志；确认未启用 `CURSOR_BRIDGE_SUBAGENT_MODE=sync` |
| 需要看协议原文 | 解码失败 | 查看 `$TMPDIR/bidi-dump-<append_seqno>.bin` |

## 八、版本核对

```sh
./cursor-magpie-bridge --version   # 期望 0.2.24
```

版本改动时需要同步 `server/src/bin/cursor-magpie-bridge.rs` 的三处字符串（`--version`、Usage、User-Agent）与下游插件的 `integrity.json`。完整流程见 [SYNC.md](./SYNC.md)。

## 九、下游插件如何构建

插件固定本仓库的引擎标签，直接克隆源码构建，不再对上游打补丁：

```sh
git clone --branch engine-0.2.24 --depth 1 \
  https://github.com/kingchen95272025/cursor-byok-enhanced.git "$build/source"
test "$(git -C "$build/source" rev-parse HEAD)" = "<pinned-commit>"
cargo build --manifest-path "$build/source/Cargo.toml" --locked --release \
  -p cursor-server --bin cursor-magpie-bridge
```

固定 commit 以插件构建脚本中的常量为准；升级标签与重建平台的流程见 [SYNC.md](./SYNC.md)。
