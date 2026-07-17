# 集群连接与 Overview

## 功能说明

KafkaController 直接通过 librdkafka 连接 Kafka Broker，不经过 HTTP 服务。Overview 先读取轻量 Metadata，再按 Broker 加载可获取的全部配置属性；连接、取消、重试和配置加载均由同一集群运行时状态管理。

## Client ID

- 新建连接配置使用 `KafkaController-<8位字母数字>`，后缀字符范围为 `0-9A-Za-z`。
- 首次自动创建的默认集群同样生成随机 Client ID。
- 已保存的旧配置保留原 Client ID，不执行静默批量迁移。
- 断开或连接失败时可以手工编辑 Client ID，也可以点击刷新按钮重新生成。
- 连接中和已连接状态锁定 Client ID；保存时会再次校验状态，避免绕过界面修改运行中客户端标识。
- 主 Producer、消息浏览临时 Consumer 和旧版消费者组 Offset Commit Consumer 使用当前连接配置中的同一 Client ID。

## 连接、取消与资源释放

每次点击连接都会创建新的 `KafkaClient` 和 librdkafka handle，不复用上一次尝试的 Socket。连接状态持续超过一秒后，“连接服务器”按钮变为“取消连接”。

取消采用安全的逻辑取消：

1. 当前 attempt 立即失效，界面恢复为未连接状态，可马上再次连接。
2. 新连接生成新的 attempt ID、generation、KafkaClient 和 handle。
3. 旧请求返回成功或失败时先校验 attempt ID 与 generation，过期结果不会更新新会话。
4. 正在执行的同步 `rd_kafka_metadata` 不会被其他线程强制销毁，避免 use-after-free。
5. 每个 detached C 调用显式持有对应 `KafkaClient`；请求返回或达到配置超时后，旧客户端进入后台销毁队列并执行 `rd_kafka_destroy`，最终关闭 Socket。

取消不会承诺立即中断操作系统 Socket。若请求超时设置为 120 秒并持续快速取消重试，超时窗口内可能暂时并存多个废弃 handle；这些资源会在各自请求返回后回落，不会进入客户端缓存或被后续连接复用。

## Cluster Metadata

Overview 的 Cluster Metadata 使用两阶段加载：

1. 读取 Broker、Topic 和分区数量等轻量 Metadata。
2. 对每个 Broker 调用 `DescribeConfigs(BROKER)`；每批最多并发四个请求，单个结果返回后立即更新对应 Broker。

请求不指定配置项名称，因此会读取 Broker 当前允许返回的全部配置属性。界面将以下常见属性优先展示，其余属性按名称排序：

- Broker 身份与监听：`node.id`、`broker.id`、`listeners`、`advertised.listeners`。
- 副本与一致性：`default.replication.factor`、`min.insync.replicas`、`unclean.leader.election.enable`。
- Topic 与日志：`num.partitions`、`auto.create.topics.enable`、`log.dirs`、`log.retention.*`、`log.segment.bytes`。
- 消息与内部 Topic：`message.max.bytes`、`replica.fetch.max.bytes`、`offsets.topic.replication.factor`、`transaction.state.log.replication.factor`。
- 协议兼容：`inter.broker.protocol.version`、`log.message.format.version`。

配置列表支持按名称和值搜索，并展示来源、默认和只读标记。敏感配置只显示“敏感配置”，其值不会从 C Bridge 复制到 Swift。

完整 Overview 刷新使用统一加载锁。Metadata 每次成功发布都会递增 revision；Broker 配置结果发布前必须匹配当前客户端、连接 generation 和 Metadata revision，快速重复刷新或切换连接不会写入过期结果。

## Kafka 兼容性

- `DescribeConfigs` 需要 Kafka 0.11 或更高版本，并要求相应 Describe Configs ACL。
- 更老 Broker、权限不足、超时或单 Broker 消失时，仅在该 Broker 下显示错误，不清空已加载 Metadata，也不阻断其他 Broker。
- 消费者组列表对旧 Kafka 的两阶段加载和创建兼容策略见 [新增消费者组](consumer-group-creation.md)。

## 日志与验证

可通过以下稳定关键字串联排查：

- `KAFKA_CLUSTER_CONNECTION`：连接开始、开放取消、取消、成功、失败和断开。
- `KAFKA_CLIENT_LIFECYCLE`：客户端创建、进入销毁队列及 handle/Socket 释放完成。
- `BROKER_CONFIG_LOAD`：全部 Broker 配置及单 Broker 返回结果。
- `GROUP_LIST_LOAD`：消费者组轻量列表和串行 Describe 补全。

运行相关自动化测试：

```bash
xcodebuild test \
  -project KafkaController.xcodeproj \
  -scheme KafkaController \
  -destination 'platform=macOS,arch=arm64'
```

连接生命周期测试会控制第一次请求迟到、取消后立即发起第二次连接，并验证两次使用不同客户端、旧结果不覆盖新状态，以及断开后 C Bridge 活动客户端计数回到基线。另有真实 Metadata 失败用例验证请求结束后执行最终销毁。
