import Foundation

enum KafkaDebugRunner {
    static func runBootstrapCheck() async {
        let bootstrapServers = ProcessInfo.processInfo.environment["KAFKA_BOOTSTRAP_SERVERS"] ?? "172.16.9.71:9092"

        do {
            let client = try KafkaClient(config: KafkaConfig(bootstrapServers: bootstrapServers))
            try await client.testConnection()

            let metadata = try await client.fetchMetadata()
            print("Kafka connection succeeded: \(bootstrapServers)")

            if metadata.brokers.isEmpty {
                print("No Kafka brokers were returned.")
            } else {
                for broker in metadata.brokers {
                    print("Broker id=\(broker.id) host=\(broker.host) port=\(broker.port)")
                }
            }

            if metadata.topics.isEmpty {
                print("No Kafka topics were returned.")
            } else {
                for topic in metadata.topics {
                    print("Topic name=\(topic.name) partitions=\(topic.partitionCount)")
                }
            }

            await runConsumerGroupCheck(client: client)
        } catch {
            print("Kafka debug check failed: \(error.localizedDescription)")
        }
    }

    static func runConsumerGroupCheck(client: KafkaClient) async {
        do {
            let consumerGroups = try await client.fetchConsumerGroups()

            if consumerGroups.isEmpty {
                print("No Kafka consumer groups were returned.")
                return
            }

            for group in consumerGroups {
                print(
                    "ConsumerGroup id=\(group.groupID) state=\(group.state) type=\(group.type) assignor=\(group.partitionAssignor ?? "-")"
                )

                if group.topics.isEmpty {
                    print("  No assigned topics.")
                } else {
                    for topic in group.topics {
                        print("  Topic name=\(topic.name) assignedPartitions=\(topic.partitionCount)")
                    }
                }

                if group.members.isEmpty {
                    print("  No active members.")
                } else {
                    for member in group.members {
                        print(
                            "  Member consumerID=\(member.consumerID) clientID=\(member.clientID) host=\(member.host) groupInstanceID=\(member.groupInstanceID ?? "-")"
                        )

                        if member.assignments.isEmpty {
                            print("    No assignments.")
                        } else {
                            for assignment in member.assignments {
                                print("    Assignment topic=\(assignment.topic) partition=\(assignment.partition)")
                            }
                        }
                    }
                }
            }
        } catch {
            print("Kafka consumer group check failed: \(error.localizedDescription)")
        }
    }
}
