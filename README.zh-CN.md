# BadTower

Updated: 2026-09-25

**[English](README.md)**。本文件为简体中文版，以英文版为准。

BadTower 是 LicoLand 的**服务层（Service Layer）**：一个纯粹、协议中立的
通讯站。原生通讯能力就是它的产品。

获批 Native Station Contract 直接提供对不透明 Transport Unit 的有界
Reserve、Submit、Claim、Settle，以及健康、容量、持久性、压力控制、恢复和
优雅关闭。它不包含 agent、task、tool、resource、session、federation、
endpoint trust 或外部协议语义，并且必须在没有插件时完整工作。

通讯站无需插件即可运行。每个外置插件都是独立进程，有自己的监听器、配置、
资源预算和测试。Core 从不发现、加载、嵌入或监督插件。

一个插件的增删、崩溃、过载、升级、回滚或退役不得改变 Core 产物、原生契约、
持久化 schema 或其他插件。“插件需要”不足以扩大原生契约；只有对直接原生
client 独立有用且通过 Core 验收的能力才可进入 Core。

BadTower 不是 endpoint trust layer 或外部协议权威。Station Signal 不能证明
identity、authenticity、integrity、freshness、replay rejection、endpoint
receipt、approval、task completion、tool effect 或业务确认。观测不得暴露
payload、协议内容、key、credential、endpoint identifier、machine identity
或 raw runtime state。

当前源码实现一个原生 Station Instance 候选：Pebble 支撑的 mailbox 存储，
承载原生 HTTP 契约与 `btm1` 准入、`btr1` 撤销。服务以单节点方式运行。

仓库也包含隔离的 External Extension Contract 与一个独立构建的
`cordinary.mailbox.v1` 插件。两者都是隔离候选源码，不进入 Core 依赖图，也未获
生产准入。验证、发布、支持与运营相互独立，不能互相推导。
详见[当前状态](docs/STATUS.md)。

仓库还实现了使用严格 manifest、分离 Ed25519 签名和有界独立校验的确定性
标准节点包。本地实现和校验不构成发布声明。

启动服务：

```sh
badtower --config /path/to/badtower.station.config.v1.json
```

校验配置：

```sh
badtowerctl check-config --config /path/to/badtower.station.config.v1.json
```

执行仓库验证：

```sh
go test -race ./...
go vet ./...
go build ./...
```

## 文档

- [产品概述（英文规范）](PRODUCT.md)
- [领域语言（英文规范）](CONTEXT.md)
- [当前状态（英文规范）](docs/STATUS.md)
- [文档索引（英文规范）](docs/README.md)
- [架构（英文规范）](docs/architecture/ARCHITECTURE.md)
- [运维手册](docs/RUNBOOK.md)
- [兼容性](docs/COMPATIBILITY.md)
- [标准节点包](docs/functionality/NODE-PACKAGE.md)
- [External Extension Contract](docs/functionality/EXTERNAL-EXTENSION-CONTRACT.md)
- [External plugin package](docs/functionality/EXTERNAL-PLUGIN-PACKAGE.md)
- [安全策略](SECURITY.md)
- [贡献指南](CONTRIBUTING.md)
- [变更日志](CHANGELOG.md)

许可证：[AGPL-3.0-or-later](LICENSE)。
