import Combine
import Foundation
import SwiftData

@MainActor
final class KafkaConfigurationViewModel: ObservableObject {
    enum ClusterConnectionStatus: Equatable {
        case disconnected
        case connecting
        case connected
        case failed(String)
    }

    struct ClusterRuntimeState {
        var status: ClusterConnectionStatus = .disconnected
        var metadata: KafkaMetadata?
        var consumerGroups: [KafkaConsumerGroup] = []
        var hasLoadedConsumerGroups = false
        var lastConnectedConfiguration: KafkaConnectionConfiguration?
        var isRefreshingMetadata = false
        var isRefreshingConsumerGroups = false
    }

    @Published private var runtimeStates: [PersistentIdentifier: ClusterRuntimeState] = [:]

    func status(for clusterID: PersistentIdentifier) -> ClusterConnectionStatus {
        runtimeStates[clusterID]?.status ?? .disconnected
    }

    func metadata(for clusterID: PersistentIdentifier) -> KafkaMetadata? {
        runtimeStates[clusterID]?.metadata
    }

    func consumerGroups(for clusterID: PersistentIdentifier) -> [KafkaConsumerGroup] {
        runtimeStates[clusterID]?.consumerGroups ?? []
    }

    func needsReconnect(for clusterID: PersistentIdentifier, configuration: KafkaConnectionConfiguration) -> Bool {
        guard let lastConnectedConfiguration = runtimeStates[clusterID]?.lastConnectedConfiguration else {
            return false
        }

        return lastConnectedConfiguration != configuration
    }

    func isRefreshingMetadata(for clusterID: PersistentIdentifier) -> Bool {
        runtimeStates[clusterID]?.isRefreshingMetadata ?? false
    }

    func isRefreshingConsumerGroups(for clusterID: PersistentIdentifier) -> Bool {
        runtimeStates[clusterID]?.isRefreshingConsumerGroups ?? false
    }

    func hasLoadedConsumerGroups(for clusterID: PersistentIdentifier) -> Bool {
        runtimeStates[clusterID]?.hasLoadedConsumerGroups ?? false
    }

    func connect(clusterID: PersistentIdentifier, configuration: KafkaConnectionConfiguration) async {
        let bootstrapServers = configuration.bootstrapServers.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !bootstrapServers.isEmpty else {
            runtimeStates[clusterID] = ClusterRuntimeState(
                status: .failed(LanguageManager.shared.string("error.bootstrapRequired")),
                metadata: nil,
                lastConnectedConfiguration: nil
            )
            return
        }

        runtimeStates[clusterID, default: ClusterRuntimeState()].status = .connecting

        do {
            let client = try KafkaClient(
                config: configuration.kafkaConfig,
                timeoutMilliseconds: Int32(configuration.requestTimeoutMilliseconds)
            )
            try await client.testConnection()

            runtimeStates[clusterID] = ClusterRuntimeState(
                status: .connected,
                metadata: nil,
                consumerGroups: [],
                hasLoadedConsumerGroups: false,
                lastConnectedConfiguration: configuration,
                isRefreshingMetadata: false,
                isRefreshingConsumerGroups: false
            )
        } catch {
            runtimeStates[clusterID] = ClusterRuntimeState(
                status: .failed(error.localizedDescription),
                metadata: nil,
                lastConnectedConfiguration: nil,
                isRefreshingMetadata: false
            )
        }
    }

    func refreshMetadata(clusterID: PersistentIdentifier) async {
        guard var state = runtimeStates[clusterID],
              let configuration = state.lastConnectedConfiguration,
              state.status == .connected,
              !state.isRefreshingMetadata else {
            return
        }

        state.isRefreshingMetadata = true
        runtimeStates[clusterID] = state

        do {
            let client = try KafkaClient(
                config: configuration.kafkaConfig,
                timeoutMilliseconds: Int32(configuration.requestTimeoutMilliseconds)
            )
            let metadata = try await client.fetchMetadata()

            runtimeStates[clusterID]?.metadata = metadata
            runtimeStates[clusterID]?.isRefreshingMetadata = false
        } catch {
            runtimeStates[clusterID]?.status = .failed(error.localizedDescription)
            runtimeStates[clusterID]?.isRefreshingMetadata = false
        }
    }

    func refreshTopic(
        clusterID: PersistentIdentifier,
        topicName: String
    ) async throws -> KafkaTopicInfo {
        guard let configuration = runtimeStates[clusterID]?.lastConnectedConfiguration else {
            throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.clusterNotConnected"))
        }

        let client = try KafkaClient(
            config: configuration.kafkaConfig,
            timeoutMilliseconds: Int32(configuration.requestTimeoutMilliseconds)
        )
        let metadata = try await client.fetchMetadata()

        runtimeStates[clusterID]?.metadata = metadata

        guard let topic = metadata.topics.first(where: { $0.name == topicName }) else {
            throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.topicNotFoundAfterRefresh", topicName))
        }

        return topic
    }

    func refreshConsumerGroups(clusterID: PersistentIdentifier) async {
        guard var state = runtimeStates[clusterID],
              let configuration = state.lastConnectedConfiguration,
              state.status == .connected,
              !state.isRefreshingConsumerGroups else {
            return
        }

        state.isRefreshingConsumerGroups = true
        runtimeStates[clusterID] = state

        do {
            let client = try KafkaClient(
                config: configuration.kafkaConfig,
                timeoutMilliseconds: Int32(configuration.requestTimeoutMilliseconds)
            )
            let consumerGroups = try await client.fetchConsumerGroups()

            runtimeStates[clusterID]?.consumerGroups = consumerGroups
            runtimeStates[clusterID]?.hasLoadedConsumerGroups = true
            runtimeStates[clusterID]?.isRefreshingConsumerGroups = false
        } catch {
            runtimeStates[clusterID]?.status = .failed(error.localizedDescription)
            runtimeStates[clusterID]?.isRefreshingConsumerGroups = false
        }
    }

    func refreshConsumerGroup(
        clusterID: PersistentIdentifier,
        groupID: String
    ) async throws -> KafkaConsumerGroup {
        guard let configuration = runtimeStates[clusterID]?.lastConnectedConfiguration else {
            throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.clusterNotConnected"))
        }

        let client = try KafkaClient(
            config: configuration.kafkaConfig,
            timeoutMilliseconds: Int32(configuration.requestTimeoutMilliseconds)
        )
        let consumerGroups = try await client.fetchConsumerGroups()

        runtimeStates[clusterID]?.consumerGroups = consumerGroups
        runtimeStates[clusterID]?.hasLoadedConsumerGroups = true

        guard let group = consumerGroups.first(where: { $0.groupID == groupID }) else {
            throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.consumerGroupNotFoundAfterRefresh", groupID))
        }

        return group
    }

    func fetchPartitionMessages(
        clusterID: PersistentIdentifier,
        topic: String,
        partition: Int32,
        count: Int,
        position: KafkaMessageFetchPosition
    ) async throws -> [KafkaMessageRecord] {
        guard let configuration = runtimeStates[clusterID]?.lastConnectedConfiguration else {
            throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.clusterNotConnected"))
        }

        let client = try KafkaClient(
            config: configuration.kafkaConfig,
            timeoutMilliseconds: Int32(configuration.requestTimeoutMilliseconds)
        )

        return try await client.fetchPartitionMessages(
            topic: topic,
            partition: partition,
            count: count,
            position: position
        )
    }

    func fetchTopicMessages(
        clusterID: PersistentIdentifier,
        topic: KafkaTopicInfo,
        partition: Int32?,
        count: Int,
        position: KafkaMessageFetchPosition
    ) async throws -> [KafkaMessageRecord] {
        if let partition {
            return try await fetchPartitionMessages(
                clusterID: clusterID,
                topic: topic.name,
                partition: partition,
                count: count,
                position: position
            )
        }

        var collectedMessages: [KafkaMessageRecord] = []
        for partitionInfo in topic.partitions.sorted(by: { $0.id < $1.id }) {
            let partitionMessages = try await fetchPartitionMessages(
                clusterID: clusterID,
                topic: topic.name,
                partition: partitionInfo.id,
                count: count,
                position: position
            )
            collectedMessages.append(contentsOf: partitionMessages)
        }

        return collectedMessages.sorted { lhs, rhs in
            let lhsTime = lhs.timestamp?.timeIntervalSince1970 ?? 0
            let rhsTime = rhs.timestamp?.timeIntervalSince1970 ?? 0

            if lhsTime == rhsTime {
                if position == .latest {
                    if lhs.offset == rhs.offset {
                        return lhs.partition < rhs.partition
                    }
                    return lhs.offset > rhs.offset
                }

                if lhs.offset == rhs.offset {
                    return lhs.partition < rhs.partition
                }
                return lhs.offset < rhs.offset
            }

            return position == .latest ? lhsTime > rhsTime : lhsTime < rhsTime
        }
    }

    func produceMessage(
        clusterID: PersistentIdentifier,
        topic: String,
        partition: Int32?,
        key: String?,
        value: String
    ) async throws {
        guard let configuration = runtimeStates[clusterID]?.lastConnectedConfiguration else {
            throw KafkaClientError.operationFailed("Cluster is not connected.")
        }

        let client = try KafkaClient(
            config: configuration.kafkaConfig,
            timeoutMilliseconds: Int32(configuration.requestTimeoutMilliseconds)
        )

        try await client.produceMessage(
            topic: topic,
            partition: partition,
            key: key?.isEmpty == true ? nil : key,
            value: value
        )
    }

    func createTopic(
        clusterID: PersistentIdentifier,
        name: String,
        partitionCount: Int32,
        replicationFactor: Int16
    ) async throws {
        guard let configuration = runtimeStates[clusterID]?.lastConnectedConfiguration else {
            throw KafkaClientError.operationFailed("Cluster is not connected.")
        }

        let client = try KafkaClient(
            config: configuration.kafkaConfig,
            timeoutMilliseconds: Int32(configuration.requestTimeoutMilliseconds)
        )

        try await client.createTopic(
            name: name,
            partitionCount: partitionCount,
            replicationFactor: replicationFactor
        )

        let metadata = try await client.fetchMetadata()
        runtimeStates[clusterID]?.metadata = metadata
    }

    func deleteTopic(
        clusterID: PersistentIdentifier,
        topicName: String
    ) async throws {
        guard let configuration = runtimeStates[clusterID]?.lastConnectedConfiguration else {
            throw KafkaClientError.operationFailed("Cluster is not connected.")
        }

        let client = try KafkaClient(
            config: configuration.kafkaConfig,
            timeoutMilliseconds: Int32(configuration.requestTimeoutMilliseconds)
        )

        try await client.deleteTopic(name: topicName)
        let metadata = try await client.fetchMetadata()
        runtimeStates[clusterID]?.metadata = metadata
    }

    func disconnect(clusterID: PersistentIdentifier) {
        runtimeStates[clusterID]?.status = .disconnected
        runtimeStates[clusterID]?.metadata = nil
        runtimeStates[clusterID]?.consumerGroups = []
        runtimeStates[clusterID]?.hasLoadedConsumerGroups = false
        runtimeStates[clusterID]?.lastConnectedConfiguration = nil
        runtimeStates[clusterID]?.isRefreshingMetadata = false
        runtimeStates[clusterID]?.isRefreshingConsumerGroups = false
    }

    func removeClusterState(clusterID: PersistentIdentifier) {
        runtimeStates.removeValue(forKey: clusterID)
    }
}
