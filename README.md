# KafkaController

KafkaController 是一个原生 macOS Kafka 桌面管理客户端。应用直接通过 librdkafka 连接 Kafka Broker，用 SwiftUI 提供多集群连接、Metadata、Topic、消息和消费者组管理能力，不依赖额外的 HTTP 服务。

## 当前功能

### 集群连接

- 新增、编辑、删除并持久化多个 Kafka 集群配置。
- 左侧 Cluster 列表支持拖拽排序，人工顺序会持久化并在重启后保持不变。
- 新建配置默认生成 `KafkaController-<8位字母数字>` Client ID。
- 断开或连接失败时可以编辑、刷新 Client ID；连接中和已连接时保持锁定。
- 连接超过一秒后可以取消，取消后能够立即使用全新的 Kafka handle 和 Socket 重试。
- 支持英文和简体中文界面。

### Overview 与 Cluster Metadata

- 展示 Broker、Topic、分区数量和 Broker 地址。
- 按 Broker 渐进读取 `DescribeConfigs` 能够返回的全部配置属性。
- 常见 Kafka 配置优先展示，其余配置按名称排序。
- Broker 配置采用“配置项、当前值、来源与属性”三列布局，支持搜索、匹配计数、默认和只读标记；配置行由系统滚动容器按需渲染。
- 敏感配置值不会复制到 Swift；单 Broker 失败不影响其他 Metadata。

### Topic 与消息

- 使用轻量 Metadata 快速展示 Topic 摘要。
- 按需加载分区 Leader、Replica、ISR、Low Watermark 和 High Watermark。
- 创建和删除 Topic。
- 查询 Topic 关联的消费者组。
- 按单分区或全部分区浏览最早/最新消息，支持数量限制、内容过滤和复制。
- 向指定 Topic 发送单条消息，可选 Key 和分区。

### 消费者组

- 先通过 `ListConsumerGroups` 展示轻量列表，再逐个调用 `DescribeConsumerGroups` 补全状态和类型。
- 按需加载成员、分区分配、提交 Offset、High Watermark 和 Lag。
- 通过为 Topic 全部分区写入 `Latest` 或 `Earliest` Offset 创建消费者组。
- Kafka 2.4 及以上优先使用 `AlterConsumerGroupOffsets`，旧版本在明确不支持时回退到 Offset Commit。

## 架构

```text
SwiftUI Features
  -> KafkaConfigurationViewModel（MainActor 状态与请求代次）
  -> KafkaClient（Swift 异步边界与资源生命周期）
  -> KafkaBridge（C 数据复制与 librdkafka API）
  -> librdkafka
  -> Kafka Broker
```

连接配置及左侧列表人工顺序通过 SwiftData 保存为 `ClusterConfigurationRecord`，CloudKit 同步关闭。网络层返回 C 快照后立即复制为 Swift 值类型，避免界面持有 librdkafka event 或 metadata 指针。

连接取消采用 attempt ID 与 generation 隔离。旧同步请求不会被其他线程强制销毁；请求返回或超时后，持有它的 `KafkaClient` 在后台执行 `rd_kafka_destroy` 并释放 Socket。新重试始终创建独立客户端，不复用废弃 handle。

## 环境要求

- Apple Silicon Mac。
- macOS 15.6 或更高版本。
- 支持当前工程格式和 macOS 15.6 SDK 的 Xcode。
- 本机开发签名；公开分发另需 Developer ID Application 证书和公证凭据。

仓库已内置 arm64 版本的 librdkafka 2.14.0、OpenSSL、lz4 和 zstd，不需要通过 Homebrew 或 Swift Package Manager 额外安装运行库。当前版本已在 macOS 15.7.4、Apple Silicon 和 Xcode 26.2 环境完成构建与测试。

## 构建与运行

使用 Xcode：

```bash
open KafkaController.xcodeproj
```

选择 `KafkaController` scheme 后直接运行。

命令行 Debug 构建：

```bash
xcodebuild build \
  -project KafkaController.xcodeproj \
  -scheme KafkaController \
  -configuration Debug \
  -destination 'platform=macOS,arch=arm64'
```

运行测试：

```bash
xcodebuild test \
  -project KafkaController.xcodeproj \
  -scheme KafkaController \
  -destination 'platform=macOS,arch=arm64'
```

构建并安装本机 Release 应用：

```bash
chmod +x ./scripts/build-local-app.sh
./scripts/build-local-app.sh
```

脚本默认安装到 `/Applications/KafkaController.app`，并生成 `dist/KafkaController-local.zip`。签名、公证、安装路径覆盖和失败回滚见 [macOS 分发说明](docs/distribution.md)。

## 数据持久化

连接配置保存在应用沙盒：

```text
~/Library/Containers/cn.fatcarter.KafkaController/Data/Library/Application Support/KafkaController/KafkaController.store
```

首次使用固定存储路径时，应用会检查同一沙盒中的旧 `default.store`，按完整连接配置执行一次性幂等合并。迁移保留原创建/更新时间并为记录生成连续列表顺序，成功后写入标记；失败不会删除旧库或阻断应用启动。升级前已存在的 Cluster 首次加载时沿用原“最近更新优先”顺序，之后仅由人工拖拽改变位置。

## Kafka 兼容性

- 内置客户端运行库：librdkafka 2.14.0。
- Broker 全量配置依赖 Kafka 0.11 引入的 `DescribeConfigs` 和对应 ACL；更老版本仅显示该 Broker 的局部错误。
- 消费者组创建支持 Kafka 0.10 及以上版本；Kafka 0.10 至 2.3 使用兼容 Offset Commit 路径。
- Kafka 2.5 及更早版本的 ListGroups 不返回状态，Kafka 3.7 及更早版本不返回新式 Group Type；应用会在首屏列表显示后逐组 Describe 补全。
- 单组 Describe 失败会保留 List 阶段结果，并继续处理下一组。

## 已知限制

- 当前内置动态库仅包含 arm64 架构，不支持 Intel Mac。
- 界面和 SwiftData 已包含 SSL、SASL 及证书字段，但当前 Kafka 客户端创建链路只向 librdkafka 传递 `bootstrap.servers` 和 `client.id`，实际连接仅支持无认证模式。
- SASL 密码和 SSL 私钥密码当前保存在 SwiftData 字符串字段中，尚未迁移到 Keychain。
- 自定义 librdkafka 参数尚未开放。
- Broker 配置仅支持读取和展示，不支持在线修改。
- 取消连接是逻辑取消，不会跨线程中断正在执行的同步 librdkafka 请求；废弃资源会在请求返回或配置超时后释放。
- 消费者组创建不是 Broker 原子“仅当不存在时创建”操作，并发创建同名 Group ID 仍存在竞态窗口。

## 相关文档

- [集群连接与 Overview](docs/cluster-connection-and-overview.md)
- [新增消费者组](docs/consumer-group-creation.md)
- [macOS 分发说明](docs/distribution.md)
- [变更日志](docs/CHANGELOG.md)
