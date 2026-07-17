import Foundation

enum KafkaDebugRunner {
    static func runBootstrapCheck() async {
        let environment = ProcessInfo.processInfo.environment
        guard environment["KAFKA_DEBUG_BOOTSTRAP_CHECK"] == "1",
              let bootstrapServers = environment["KAFKA_BOOTSTRAP_SERVERS"]?.trimmingCharacters(in: .whitespacesAndNewlines),
              !bootstrapServers.isEmpty else {
            return
        }

        do {
            let client = try KafkaClient(
                config: KafkaConfig(
                    bootstrapServers: bootstrapServers,
                    clientID: KafkaClientIdentifier.generate()
                )
            )
            try await client.testConnection()

            let metadata = try await client.fetchMetadataSummary()
            print("Kafka调试检查 连接成功")

            if metadata.brokers.isEmpty {
                print("Kafka调试检查 未返回Broker")
            } else {
                for broker in metadata.brokers {
                    print("Kafka调试检查 Broker id=\(broker.id) host=\(broker.host) port=\(broker.port)")
                }
            }

            if metadata.topics.isEmpty {
                print("Kafka调试检查 未返回Topic")
            } else {
                for topic in metadata.topics {
                    print("Kafka调试检查 Topic name=\(topic.name) partitions=\(topic.partitionCount)")
                }
            }

            await runConsumerGroupCheck(client: client)
        } catch {
            print("Kafka调试检查 失败 error=\(error.localizedDescription)")
        }
    }

    static func runConsumerGroupCheck(client: KafkaClient) async {
        do {
            let consumerGroups = try await client.fetchConsumerGroupSummaries()

            if consumerGroups.isEmpty {
                print("Kafka调试检查 未返回消费者组")
                return
            }

            for group in consumerGroups {
                print("Kafka调试检查 ConsumerGroup id=\(group.groupID) state=\(group.state) type=\(group.type)")
            }
        } catch {
            print("Kafka调试检查 消费者组摘要失败 error=\(error.localizedDescription)")
        }
    }
}
