# 新增消费者组

## 功能说明

KafkaController 通过为指定 Topic 的全部分区写入初始 Offset，在 Broker 端创建消费者组。该操作不会启动常驻消费者、订阅 Topic 或拉取消息。

支持 Kafka 0.10 及以上版本。Kafka 2.4 及以上版本优先使用 `AlterConsumerGroupOffsets`；旧版本仅在 Broker 明确返回 `UNSUPPORTED_VERSION` 时，使用临时 Consumer 提交明确 Offset。权限、超时、网络及分区级错误不会触发兼容回退。

## 操作步骤

1. 连接 Kafka 集群并打开“消费者组”页面。
2. 点击“创建消费者组”。
3. 输入 Group ID。
4. 选择初始位置，默认值为 `Latest`。
5. 搜索并勾选一个或多个业务 Topic。
6. 点击“创建”。

创建成功后，应用会刷新轻量级消费者组摘要列表并选中新消费者组。列表发布后会在后台串行补全各消费者组的 Describe 信息；成员、Topic、消费位点和分区水位等重型详情仍仅在用户打开该消费者组时加载。若 Offset 已成功写入但列表暂时刷新失败，界面会保留成功状态并禁止重复提交，用户可关闭窗口后手动刷新列表。

## 列表加载与旧版兼容

消费者组列表采用两阶段加载，避免旧 Kafka 兼容查询阻塞首屏：

1. 先通过 `ListConsumerGroups` 获取 Group ID 和 Broker 当前能够提供的摘要字段，并立即展示列表。
2. 列表展示后，按 Group ID 顺序逐个调用 `DescribeConsumerGroups`；每组成功后立即更新对应行的状态和类型。

Kafka 2.5 及更早版本的 ListGroups 协议不返回状态，Kafka 3.7 及更早版本不返回新式 Group Type。后台 Describe 会补全真实状态；对于尚未引入新消费者组协议的旧 Broker，类型按协议语义显示为 `Classic`。单组 Describe 超时、权限不足或消费者组已经消失时，保留 List 阶段结果并继续处理下一组，不清空整个列表。重新刷新、断开连接或删除集群配置会停止过期的补全任务，避免旧结果覆盖新列表。

## Offset 语义

| 初始位置 | 写入值 | 后续消费起点 |
| --- | --- | --- |
| `Latest` | 创建时各分区的 High Watermark | 仅消费创建后到达的新消息 |
| `Earliest` | 创建时各分区的 Low Watermark | 从当前仍被 Broker 保留的最早消息开始消费 |

Offset 在用户确认创建时重新从 Broker 获取，不使用界面中可能已经过期的水位数据。选择多个 Topic 时，同一初始位置会应用到这些 Topic 的全部分区。

## 校验与限制

- Group ID 必填，前后空白会被移除，比较时区分大小写。
- 已存在的 Group ID 会被拒绝。
- 至少选择一个 Topic；重复 Topic 会自动去重。
- 不展示且不允许选择名称以 `__` 开头的 Kafka 内部 Topic。
- Kafka 不提供原子的“仅当不存在时创建消费者组”接口。应用会在写入 Offset 前实时检查同名消费者组，但两个客户端同时创建同一 Group ID 时仍存在极小竞态窗口。

## 权限要求

连接账号必须具备以下操作所需的 Kafka ACL：

- 列出消费者组并读取指定 Group ID。
- 读取 Topic 元数据、分区信息和 Offset 水位。
- 为指定消费者组和 Topic 分区修改或提交 Offset。

不同 Kafka 版本和安全插件对 ACL 名称的定义可能不同，应以集群策略为准。授权失败会直接返回 Broker 错误，不会降级为旧版提交路径。

## 实现架构

该功能是 macOS App 内部调用链，不提供 HTTP API：

```text
CreateConsumerGroupSheet
  -> KafkaConfigurationViewModel
  -> KafkaClient (Swift/C Bridge)
  -> librdkafka
  -> Kafka Broker
```

Swift 层负责表单校验、状态管理、摘要列表刷新、串行补全和详情懒加载；C Bridge 负责 List/Describe 管理 API、实时读取分区水位、同名检查及旧 Broker 兼容回退。创建流程统一使用日志关键字 `CREATE_CONSUMER_GROUP`，列表及补全流程统一使用 `GROUP_LIST_LOAD`，可结合 Group ID 排查首屏加载、单组补全和创建后刷新阶段。

## 验收建议

- 在 Kafka 2.4 及以上集群分别使用 `Latest` 和 `Earliest` 创建消费者组，核对所有选中 Topic 分区的已提交 Offset。
- 在 Kafka 0.10 至 2.3 集群验证 `UNSUPPORTED_VERSION` 回退路径。
- 在 Kafka 2.5 及更早集群确认 Group ID 先立即出现，状态和 `Classic` 类型随后逐行补全。
- 在补全过程中断开连接或连续刷新，确认过期 Describe 结果不会覆盖新列表。
- 使用缺少消费者组或 Topic 权限的账号验证错误原样返回，且不发生回退。
- 使用已存在的 Group ID 验证创建被拒绝。
