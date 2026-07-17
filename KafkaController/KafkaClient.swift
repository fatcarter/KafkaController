import Foundation
import OSLog

nonisolated final class KafkaClient: @unchecked Sendable {
    private struct DestructionHandle: @unchecked Sendable {
        let value: OpaquePointer
    }

    private static let logger = Logger(
        subsystem: Bundle.main.bundleIdentifier ?? "KafkaController",
        category: "KafkaClientLifecycle"
    )

    private let handle: OpaquePointer
    private let timeoutMilliseconds: Int32
    private let lifecycleID = UUID()

    init(config: KafkaConfig, timeoutMilliseconds: Int32 = 5_000) throws {
        var errorBuffer = Array<CChar>(repeating: 0, count: 512)

        guard let bootstrapServers = config.bootstrapServers.cString(using: .utf8),
              let clientID = config.clientID.cString(using: .utf8) else {
            throw KafkaClientError.invalidStringEncoding
        }

        guard let rawHandle = kc_kafka_client_create(
            bootstrapServers,
            clientID,
            &errorBuffer,
            errorBuffer.count
        ) else {
            throw KafkaClientError.initializationFailed(String(cString: errorBuffer))
        }

        handle = rawHandle
        self.timeoutMilliseconds = timeoutMilliseconds
        Self.logger.debug("[KAFKA_CLIENT_LIFECYCLE] Kafka客户端已创建 lifecycleID=\(self.lifecycleID.uuidString, privacy: .public) clientID=\(config.clientID, privacy: .public)")
    }

    deinit {
        // detached 调用显式持有 self，因此进入此处时已无 C 请求使用 handle；销毁转到后台避免阻塞主线程。
        let handle = DestructionHandle(value: handle)
        let lifecycleID = lifecycleID
        Self.logger.debug("[KAFKA_CLIENT_LIFECYCLE] Kafka客户端进入销毁队列 lifecycleID=\(lifecycleID.uuidString, privacy: .public)")
        DispatchQueue.global(qos: .utility).async {
            kc_kafka_client_destroy(handle.value)
            Self.logger.info("[KAFKA_CLIENT_LIFECYCLE] Kafka客户端及Socket已释放 lifecycleID=\(lifecycleID.uuidString, privacy: .public)")
        }
    }

    func testConnection() async throws {
        try await Task.detached(priority: .userInitiated) { [self] in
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

    func fetchMetadataSummary() async throws -> KafkaMetadataSummary {
        try await Task.detached(priority: .userInitiated) { [self] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)
            var snapshot = KCMetadataSummarySnapshot(brokers: nil, brokerCount: 0, topics: nil, topicCount: 0)

            defer { kc_kafka_metadata_summary_free(&snapshot) }

            let result = kc_kafka_client_fetch_metadata_summary(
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
                return KafkaTopicSummary(
                    name: topic.name.map(String.init(cString:)) ?? "",
                    partitionCount: topic.partitionCount
                )
            }
            return KafkaMetadataSummary(brokers: brokers, topics: topics)
        }.value
    }

    func fetchBrokerConfiguration(brokerID: Int32) async throws -> KafkaBrokerConfiguration {
        try await Task.detached(priority: .utility) { [self] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)
            var snapshot = KCBrokerConfigSnapshot(brokerID: brokerID, entries: nil, entryCount: 0)

            defer { kc_kafka_broker_config_snapshot_free(&snapshot) }

            let result = kc_kafka_client_describe_broker_configs(
                handle,
                brokerID,
                timeoutMilliseconds,
                &snapshot,
                &errorBuffer,
                errorBuffer.count
            )
            guard result == 0 else {
                throw KafkaClientError.operationFailed(String(cString: errorBuffer))
            }

            let entries = (0 ..< Int(snapshot.entryCount)).map { index in
                let entry = snapshot.entries![index]
                return KafkaBrokerConfigEntry(
                    name: entry.name.map(String.init(cString:)) ?? "",
                    value: entry.value.map(String.init(cString:)),
                    source: entry.source,
                    isReadOnly: entry.isReadOnly != 0,
                    isDefault: entry.isDefault != 0,
                    isSensitive: entry.isSensitive != 0
                )
            }
            return KafkaBrokerConfiguration(brokerID: snapshot.brokerID, entries: entries)
        }.value
    }

    func fetchTopicDetail(name: String) async throws -> KafkaTopicInfo {
        try await Task.detached(priority: .userInitiated) { [self] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)
            var snapshot = KCTopicDetailSnapshot(topic: KCTopicInfo(), hasTopic: 0)

            defer { kc_kafka_topic_detail_free(&snapshot) }

            let result = name.withCString { topicName in
                kc_kafka_client_fetch_topic_detail(
                    handle,
                    topicName,
                    timeoutMilliseconds,
                    &snapshot,
                    &errorBuffer,
                    errorBuffer.count
                )
            }
            guard result == 0, snapshot.hasTopic != 0 else {
                throw KafkaClientError.operationFailed(String(cString: errorBuffer))
            }

            let topic = snapshot.topic
            let partitions = (0 ..< Int(topic.partitionCount)).map { partitionIndex in
                let partition = topic.partitions![partitionIndex]
                let replicaBrokerIDs = (0 ..< Int(partition.replicaBrokerIDCount)).map {
                    partition.replicaBrokerIDs![$0]
                }
                let inSyncReplicaBrokerIDs = (0 ..< Int(partition.inSyncReplicaBrokerIDCount)).map {
                    partition.inSyncReplicaBrokerIDs![$0]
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
                name: topic.name.map(String.init(cString:)) ?? name,
                partitionCount: topic.partitionCount,
                partitions: partitions
            )
        }.value
    }

    func fetchConsumerGroupSummaries() async throws -> [KafkaConsumerGroupSummary] {
        try await Task.detached(priority: .userInitiated) { [self] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)
            var snapshot = KCConsumerGroupSummarySnapshot(groups: nil, groupCount: 0)

            defer { kc_kafka_consumer_group_summaries_free(&snapshot) }

            let result = kc_kafka_client_fetch_consumer_group_summaries(
                handle,
                timeoutMilliseconds,
                &snapshot,
                &errorBuffer,
                errorBuffer.count
            )
            guard result == 0 else {
                throw KafkaClientError.operationFailed(String(cString: errorBuffer))
            }

            return (0 ..< Int(snapshot.groupCount)).map { index in
                let group = snapshot.groups![index]
                return KafkaConsumerGroupSummary(
                    groupID: group.groupID.map(String.init(cString:)) ?? "",
                    state: group.state.map(String.init(cString:)) ?? "",
                    type: group.type.map(String.init(cString:)) ?? ""
                )
            }
        }.value
    }

    func describeConsumerGroupSummary(groupID: String) async throws -> KafkaConsumerGroupSummary {
        try await Task.detached(priority: .utility) { [self] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)
            var snapshot = KCConsumerGroupSummarySnapshot(groups: nil, groupCount: 0)

            defer { kc_kafka_consumer_group_summaries_free(&snapshot) }

            let result = groupID.withCString { rawGroupID in
                kc_kafka_client_describe_consumer_group_summary(
                    handle,
                    rawGroupID,
                    timeoutMilliseconds,
                    &snapshot,
                    &errorBuffer,
                    errorBuffer.count
                )
            }
            guard result == 0,
                  snapshot.groupCount == 1,
                  let group = snapshot.groups?.pointee else {
                let message = String(cString: errorBuffer)
                throw KafkaClientError.operationFailed(
                    message.isEmpty ? "Consumer group description is empty." : message
                )
            }

            return KafkaConsumerGroupSummary(
                groupID: group.groupID.map(String.init(cString:)) ?? groupID,
                state: group.state.map(String.init(cString:)) ?? "",
                type: group.type.map(String.init(cString:)) ?? ""
            )
        }.value
    }

    func fetchConsumerGroupDetail(groupID: String) async throws -> KafkaConsumerGroup {
        try await Task.detached(priority: .userInitiated) { [self] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)
            var snapshot = KCConsumerGroupDetailSnapshot(group: KCConsumerGroupInfo(), hasGroup: 0)

            defer { kc_kafka_consumer_group_detail_free(&snapshot) }

            let result = groupID.withCString { rawGroupID in
                kc_kafka_client_fetch_consumer_group_detail(
                    handle,
                    rawGroupID,
                    timeoutMilliseconds,
                    &snapshot,
                    &errorBuffer,
                    errorBuffer.count
                )
            }
            guard result == 0, snapshot.hasGroup != 0 else {
                throw KafkaClientError.operationFailed(String(cString: errorBuffer))
            }

            return Self.makeConsumerGroup(from: snapshot.group)
        }.value
    }

    func fetchMetadata() async throws -> KafkaMetadata {
        try await Task.detached(priority: .userInitiated) { [self] in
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
        try await Task.detached(priority: .userInitiated) { [self] in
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

            return (0 ..< Int(snapshot.groupCount)).map {
                Self.makeConsumerGroup(from: snapshot.groups![$0])
            }
        }.value
    }

    nonisolated private static func makeConsumerGroup(from group: KCConsumerGroupInfo) -> KafkaConsumerGroup {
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

    func createConsumerGroup(
        request: KafkaConsumerGroupCreationRequest
    ) async throws -> KafkaConsumerGroupCreationStrategy {
        try await Task.detached(priority: .userInitiated) { [self] in
            var errorBuffer = Array<CChar>(repeating: 0, count: 512)
            var allocatedTopicNames: [UnsafeMutablePointer<CChar>] = []
            defer {
                allocatedTopicNames.forEach { free($0) }
            }

            for topic in request.topics {
                guard let topicName = strdup(topic) else {
                    throw KafkaClientError.operationFailed("Failed to allocate Kafka topic name.")
                }
                allocatedTopicNames.append(topicName)
            }

            let topicNamePointers: [UnsafePointer<CChar>?] = allocatedTopicNames.map {
                UnsafePointer($0)
            }
            var rawStrategy = KCConsumerGroupCreationStrategyAlterOffsets

            let result = request.groupID.withCString { groupID in
                topicNamePointers.withUnsafeBufferPointer { topics in
                    kc_kafka_client_create_consumer_group(
                        handle,
                        groupID,
                        topics.baseAddress,
                        Int32(topics.count),
                        request.initialPosition == .latest
                            ? KCConsumerGroupInitialOffsetLatest
                            : KCConsumerGroupInitialOffsetEarliest,
                        timeoutMilliseconds,
                        &rawStrategy,
                        &errorBuffer,
                        errorBuffer.count
                    )
                }
            }

            guard result == 0 else {
                throw KafkaClientError.operationFailed(String(cString: errorBuffer))
            }

            return rawStrategy == KCConsumerGroupCreationStrategyOffsetCommit
                ? .offsetCommit
                : .alterOffsets
        }.value
    }

    func fetchPartitionMessages(
        topic: String,
        partition: Int32,
        count: Int,
        position: KafkaMessageFetchPosition
    ) async throws -> [KafkaMessageRecord] {
        try await Task.detached(priority: .userInitiated) { [self] in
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
        try await Task.detached(priority: .userInitiated) { [self] in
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
        try await Task.detached(priority: .userInitiated) { [self] in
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
        try await Task.detached(priority: .userInitiated) { [self] in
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
