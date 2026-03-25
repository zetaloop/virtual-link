# Virtual Link

这是一个课堂实验版 Virtual Link 项目，使用 Rust 实现中心中继服务器和跨平台桌面客户端。

项目结构：

- `crates/vl-protocol`：共享协议、随机码、文件分块与序列化
- `crates/vl-server`：WebSocket 中继服务器
- `crates/vl-client-core`：客户端连接、消息与文件传输核心
- `crates/vl-client-gui`：`winio` 桌面界面

## 运行

服务器：

```bash
cargo run -p vl-server -- --listen 0.0.0.0:9000
```

客户端：

```bash
cargo run -p vl-client-gui
```

如果服务器运行在 WSL Ubuntu 中，Windows、macOS、Linux 客户端统一填写：

```text
ws://服务器IP:9000
```

## 演示流程

1. 在服务器端启动 `virtual-link-server`
2. 在内网端客户端点击创建通道，拿到 6 位随机码
3. 在外网端客户端输入同一服务器地址和随机码，点击加入通道
4. 双端连通后发送文本消息
5. 任选一端发送文件，另一端选择保存路径后接收

## 打包

客户端已写入 `cargo-packager` 基础元数据，建议在 `crates/vl-client-gui` 下执行：

```bash
cargo packager --release
```

常见目标是：

- Windows：`.exe`
- macOS：`.app`
- Linux：`.AppImage`

服务器保持为命令行二进制，直接执行 release 构建产物即可：

```bash
cargo build -p vl-server --release
```

## 校验

开发时建议执行：

```bash
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo check --workspace
```
