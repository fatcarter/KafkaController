import Foundation

final class KafkaClient {
    private let handle: OpaquePointer
    private let timeoutMilliseconds: Int32

    init(config: KafkaConfig, timeoutMilliseconds: Int32 = 5_000) throws {
        var errorBuffer = Array<CChar>(repeating: 0, count: 512)

        guard let bootstrapServers = config.bootstrapServers.cString(using: .utf8) else {
            throw KafkaClientError.invalidStringEncoding
        }

        guard let rawHandle = kc_kafka_client_create(bootstrapServers, &errorBuffer, errorBuffer.count) else {
            throw KafkaClientError.initializationFailed(String(cString: errorBuffer))
        }

        handle = rawHandle
        self.timeoutMilliseconds = timeoutMilliseconds
    }

    deinit {
        kc_kafka_client_destroy(handle)
    }

    func testConnection() async throws {
        try await Task.detached(priority: .userInitiated) { [handle, timeoutMilliseconds] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)
            let result = kc_kafka_client_test_connection(
                handle,
                timeoutMilliseconds,
                &errorBuffer,
                errorBuffer.count
            )

            guard result == 0 else {
                throw KafkaClientError.operationFailed(String(cString: errorBuffer))
            }
        }.value
    }

    func fetchMetadata() async throws -> KafkaMetadata {
        try await Task.detached(priority: .userInitiated) { [handle, timeoutMilliseconds] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)
            var snapshot = KCMetadataSnapshot(brokers: nil, brokerCount: 0, topics: nil, topicCount: 0)

            defer {
                kc_kafka_metadata_free(&snapshot)
            }

            let result = kc_kafka_client_fetch_metadata(
                handle,
                timeoutMilliseconds,
                &snapshot,
                &errorBuffer,
                errorBuffer.count
            )

            guard result == 0 else {
                throw KafkaClientError.operationFailed(String(cString: errorBuffer))
            }

            let brokers = (0 ..< Int(snapshot.brokerCount)).map { index in
                let broker = snapshot.brokers![index]
                return KafkaBrokerInfo(
                    id: broker.identifier,
                    host: broker.host.map(String.init(cString:)) ?? "",
                    port: broker.port
                )
            }

            let topics = (0 ..< Int(snapshot.topicCount)).map { index in
                let topic = snapshot.topics![index]
                let partitions = (0 ..< Int(topic.partitionCount)).map { partitionIndex in
                    let partition = topic.partitions![partitionIndex]

                    let replicaBrokerIDs = (0 ..< Int(partition.replicaBrokerIDCount)).map { replicaIndex in
                        partition.replicaBrokerIDs![replicaIndex]
                    }

                    let inSyncReplicaBrokerIDs = (0 ..< Int(partition.inSyncReplicaBrokerIDCount)).map { isrIndex in
                        partition.inSyncReplicaBrokerIDs![isrIndex]
                    }

                    return KafkaPartitionInfo(
                        id: partition.identifier,
                        leaderBrokerID: partition.leaderBrokerID,
                        replicaBrokerIDs: replicaBrokerIDs,
                        inSyncReplicaBrokerIDs: inSyncReplicaBrokerIDs,
                        lowWatermark: partition.lowWatermark >= 0 ? partition.lowWatermark : nil,
                        highWatermark: partition.highWatermark >= 0 ? partition.highWatermark : nil
                    )
                }

                return KafkaTopicInfo(
                    name: topic.name.map(String.init(cString:)) ?? "",
                    partitionCount: topic.partitionCount,
                    partitions: partitions
                )
            }

            return KafkaMetadata(brokers: brokers, topics: topics)
        }.value
    }

    func fetchConsumerGroups() async throws -> [KafkaConsumerGroup] {
        try await Task.detached(priority: .userInitiated) { [handle, timeoutMilliseconds] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)
            var snapshot = KCConsumerGroupSnapshot(groups: nil, groupCount: 0)

            defer {
                kc_kafka_consumer_groups_free(&snapshot)
            }

            let result = kc_kafka_client_fetch_consumer_groups(
                handle,
                timeoutMilliseconds,
                &snapshot,
                &errorBuffer,
                errorBuffer.count
            )

            guard result == 0 else {
                throw KafkaClientError.operationFailed(String(cString: errorBuffer))
            }

            return (0 ..< Int(snapshot.groupCount)).map { groupIndex in
                let group = snapshot.groups![groupIndex]

                let topics = (0 ..< Int(group.topicCount)).map { topicIndex in
                    let topic = group.topics![topicIndex]
                    return KafkaTopicInfo(
                        name: topic.name.map(String.init(cString:)) ?? "",
                        partitionCount: topic.partitionCount,
                        partitions: []
                    )
                }

                let members = (0 ..< Int(group.memberCount)).map { memberIndex in
                    let member = group.members![memberIndex]
                    let assignments = (0 ..< Int(member.assignmentCount)).map { assignmentIndex in
                        let assignment = member.assignments![assignmentIndex]
                        return KafkaTopicPartitionAssignment(
                            topic: assignment.topic.map(String.init(cString:)) ?? "",
                            partition: assignment.partition
                        )
                    }

                    let groupInstanceID = member.groupInstanceID.map(String.init(cString:))

                    return KafkaConsumerMember(
                        consumerID: member.consumerID.map(String.init(cString:)) ?? "",
                        clientID: member.clientID.map(String.init(cString:)) ?? "",
                        groupInstanceID: groupInstanceID?.isEmpty == true ? nil : groupInstanceID,
                        host: member.host.map(String.init(cString:)) ?? "",
                        assignments: assignments
                    )
                }

                let partitionAssignor = group.partitionAssignor.map(String.init(cString:))
                let partitionStatuses = (0 ..< Int(group.partitionStatusCount)).map { statusIndex in
                    let status = group.partitionStatuses![statusIndex]
                    let consumerID = status.consumerID.map(String.init(cString:))
                    let clientID = status.clientID.map(String.init(cString:))
                    let host = status.host.map(String.init(cString:))

                    return KafkaConsumerPartitionStatus(
                        topic: status.topic.map(String.init(cString:)) ?? "",
                        partition: status.partition,
                        consumerID: consumerID?.isEmpty == true ? nil : consumerID,
                        clientID: clientID?.isEmpty == true ? nil : clientID,
                        host: host?.isEmpty == true ? nil : host,
                        committedOffset: status.committedOffset >= 0 ? status.committedOffset : nil,
                        highWatermark: status.highWatermark >= 0 ? status.highWatermark : nil,
                        lag: status.lag >= 0 ? status.lag : nil
                    )
                }

                return KafkaConsumerGroup(
                    groupID: group.groupID.map(String.init(cString:)) ?? "",
                    state: group.state.map(String.init(cString:)) ?? "",
                    type: group.type.map(String.init(cString:)) ?? "",
                    partitionAssignor: partitionAssignor?.isEmpty == true ? nil : partitionAssignor,
                    topics: topics,
                    members: members,
                    partitionStatuses: partitionStatuses
                )
            }
        }.value
    }

    func fetchPartitionMessages(
        topic: String,
        partition: Int32,
        count: Int,
        position: KafkaMessageFetchPosition
    ) async throws -> [KafkaMessageRecord] {
        try await Task.detached(priority: .userInitiated) { [handle, timeoutMilliseconds] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)
            var snapshot = KCMessageSnapshot(messages: nil, messageCount: 0)

            defer {
                kc_kafka_message_snapshot_free(&snapshot)
            }

            let result = topic.withCString { topicName in
                kc_kafka_client_fetch_partition_messages(
                    handle,
                    topicName,
                    partition,
                    Int32(count),
                    position == .latest ? 1 : 0,
                    timeoutMilliseconds,
                    &snapshot,
                    &errorBuffer,
                    errorBuffer.count
                )
            }

            guard result == 0 else {
                throw KafkaClientError.operationFailed(String(cString: errorBuffer))
            }

            return (0 ..< Int(snapshot.messageCount)).map { index in
                let record = snapshot.messages![index]
                return KafkaMessageRecord(
                    offset: record.offset,
                    timestamp: record.timestamp >= 0 ? Date(timeIntervalSince1970: TimeInterval(record.timestamp) / 1000) : nil,
                    partition: record.partition,
                    key: record.key.map(String.init(cString:)),
                    value: record.value.map(String.init(cString:))
                )
            }
        }.value
    }

    func produceMessage(
        topic: String,
        partition: Int32?,
        key: String?,
        value: String
    ) async throws {
        try await Task.detached(priority: .userInitiated) { [handle, timeoutMilliseconds] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)

            let result = topic.withCString { topicName in
                let partitionValue = partition ?? -1
                return key?.withCString { keyCString in
                    value.withCString { valueCString in
                        kc_kafka_client_produce_message(
                            handle,
                            topicName,
                            partitionValue,
                            keyCString,
                            valueCString,
                            timeoutMilliseconds,
                            &errorBuffer,
                            errorBuffer.count
                        )
                    }
                } ?? value.withCString { valueCString in
                    kc_kafka_client_produce_message(
                        handle,
                        topicName,
                        partitionValue,
                        nil,
                        valueCString,
                        timeoutMilliseconds,
                        &errorBuffer,
                        errorBuffer.count
                    )
                }
            }

            guard result == 0 else {
                throw KafkaClientError.operationFailed(String(cString: errorBuffer))
            }
        }.value
    }

    func createTopic(
        name: String,
        partitionCount: Int32,
        replicationFactor: Int16
    ) async throws {
        try await Task.detached(priority: .userInitiated) { [handle, timeoutMilliseconds] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)

            let result = name.withCString { topicName in
                kc_kafka_client_create_topic(
                    handle,
                    topicName,
                    partitionCount,
                    replicationFactor,
                    timeoutMilliseconds,
                    &errorBuffer,
                    errorBuffer.count
                )
            }

            guard result == 0 else {
                throw KafkaClientError.operationFailed(String(cString: errorBuffer))
            }
        }.value
    }

    func deleteTopic(name: String) async throws {
        try await Task.detached(priority: .userInitiated) { [handle, timeoutMilliseconds] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)

            let result = name.withCString { topicName in
                kc_kafka_client_delete_topic(
                    handle,
                    topicName,
                    timeoutMilliseconds,
                    &errorBuffer,
                    errorBuffer.count
                )
            }

            guard result == 0 else {
                throw KafkaClientError.operationFailed(String(cString: errorBuffer))
            }
        }.value
    }
}
