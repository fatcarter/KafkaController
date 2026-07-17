import Combine
import Foundation
import OSLog
import SwiftData

/// 描述异步数据从未加载、加载中、成功到失败的完整生命周期。
///
/// 刷新失败时保留 previous 数据，避免网络波动让已经可用的界面突然清空。
enum AsyncLoadState<Value> {
    case idle
    case loading(previous: Value?)
    case loaded(Value)
    case failed(message: String, previous: Value?)

    var value: Value? {
        switch self {
        case .idle:
            return nil
        case let .loading(previous), let .failed(_, previous):
            return previous
        case let .loaded(value):
            return value
        }
    }

    var isLoading: Bool {
        if case .loading = self {
            return true
        }
        return false
    }

    var errorMessage: String? {
        if case let .failed(message, _) = self {
            return message
        }
        return nil
    }
}

@MainActor
final class KafkaConfigurationViewModel: ObservableObject {
    typealias ConnectionTester = @Sendable (KafkaClient) async throws -> Void

    private static let logger = Logger(
        subsystem: Bundle.main.bundleIdentifier ?? "KafkaController",
        category: "KafkaLoading"
    )

    enum ClusterConnectionStatus: Equatable {
        case disconnected
        case connecting
        case connected
        case failed(String)

        var allowsClientIDRegeneration: Bool {
            switch self {
            case .disconnected, .failed:
                return true
            case .connecting, .connected:
                return false
            }
        }
    }

    struct ClusterRuntimeState {
        var status: ClusterConnectionStatus = .disconnected
        var metadataSummary: KafkaMetadataSummary?
        var consumerGroupSummaries: [KafkaConsumerGroupSummary] = []
        var topicDetailStates: [String: AsyncLoadState<KafkaTopicInfo>] = [:]
        var consumerGroupDetailStates: [String: AsyncLoadState<KafkaConsumerGroup>] = [:]
        var topicConsumerGroupStates: [String: AsyncLoadState<[KafkaConsumerGroupSummary]>] = [:]
        var brokerConfigurations: [Int32: KafkaBrokerConfiguration] = [:]
        var brokerConfigurationErrors: [Int32: String] = [:]
        var lastConnectedConfiguration: KafkaConnectionConfiguration?
        var isRefreshingMetadata = false
        var isRefreshingConsumerGroups = false
        var isRefreshingBrokerConfigurations = false
        var isRefreshingClusterOverview = false
        var hasLoadedMetadata = false
        var hasLoadedConsumerGroups = false
        var hasLoadedBrokerConfigurations = false
        var canCancelConnection = false
        var topicListError: String?
        var consumerGroupListError: String?
        var requestGeneration: UInt64 = 0
        var metadataRevision: UInt64 = 0
        var consumerGroupSummaryRevision: UInt64 = 0
    }

    @Published private var runtimeStates: [PersistentIdentifier: ClusterRuntimeState] = [:]
    private var clients: [PersistentIdentifier: KafkaClient] = [:]
    private var consumerGroupSummaryEnrichmentTasks: [PersistentIdentifier: Task<Void, Never>] = [:]
    private var connectionAttemptIDs: [PersistentIdentifier: UUID] = [:]
    private var connectionCancelRevealTasks: [PersistentIdentifier: Task<Void, Never>] = [:]
    private let connectionCancelDelay: Duration
    private let connectionTester: ConnectionTester

    init(
        connectionCancelDelay: Duration = .seconds(1),
        connectionTester: @escaping ConnectionTester = { client in
            try await client.testConnection()
        }
    ) {
        self.connectionCancelDelay = connectionCancelDelay
        self.connectionTester = connectionTester
    }

    func status(for clusterID: PersistentIdentifier) -> ClusterConnectionStatus {
        runtimeStates[clusterID]?.status ?? .disconnected
    }

    func metadataSummary(for clusterID: PersistentIdentifier) -> KafkaMetadataSummary? {
        runtimeStates[clusterID]?.metadataSummary
    }

    func brokerConfigurations(for clusterID: PersistentIdentifier) -> [KafkaBrokerConfiguration] {
        guard let configurations = runtimeStates[clusterID]?.brokerConfigurations else { return [] }
        return configurations.values.sorted { $0.brokerID < $1.brokerID }
    }

    func brokerConfigurationErrors(for clusterID: PersistentIdentifier) -> [Int32: String] {
        runtimeStates[clusterID]?.brokerConfigurationErrors ?? [:]
    }

    func isRefreshingBrokerConfigurations(for clusterID: PersistentIdentifier) -> Bool {
        guard let state = runtimeStates[clusterID] else { return false }
        return state.isRefreshingClusterOverview ||
            state.isRefreshingMetadata ||
            state.isRefreshingBrokerConfigurations
    }

    func hasLoadedBrokerConfigurations(for clusterID: PersistentIdentifier) -> Bool {
        runtimeStates[clusterID]?.hasLoadedBrokerConfigurations ?? false
    }

    func canCancelConnection(for clusterID: PersistentIdentifier) -> Bool {
        runtimeStates[clusterID]?.canCancelConnection ?? false
    }

    func consumerGroupSummaries(for clusterID: PersistentIdentifier) -> [KafkaConsumerGroupSummary] {
        runtimeStates[clusterID]?.consumerGroupSummaries ?? []
    }

    func topicDetailState(
        for clusterID: PersistentIdentifier,
        topicName: String
    ) -> AsyncLoadState<KafkaTopicInfo> {
        runtimeStates[clusterID]?.topicDetailStates[topicName] ?? .idle
    }

    func consumerGroupDetailState(
        for clusterID: PersistentIdentifier,
        groupID: String
    ) -> AsyncLoadState<KafkaConsumerGroup> {
        runtimeStates[clusterID]?.consumerGroupDetailStates[groupID] ?? .idle
    }

    func topicConsumerGroupsState(
        for clusterID: PersistentIdentifier,
        topicName: String
    ) -> AsyncLoadState<[KafkaConsumerGroupSummary]> {
        runtimeStates[clusterID]?.topicConsumerGroupStates[topicName] ?? .idle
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

    func hasLoadedMetadata(for clusterID: PersistentIdentifier) -> Bool {
        runtimeStates[clusterID]?.hasLoadedMetadata ?? false
    }

    func hasLoadedConsumerGroups(for clusterID: PersistentIdentifier) -> Bool {
        runtimeStates[clusterID]?.hasLoadedConsumerGroups ?? false
    }

    func topicListError(for clusterID: PersistentIdentifier) -> String? {
        runtimeStates[clusterID]?.topicListError
    }

    func consumerGroupListError(for clusterID: PersistentIdentifier) -> String? {
        runtimeStates[clusterID]?.consumerGroupListError
    }

    /// 每次尝试都创建独立 KafkaClient；取消仅让 attempt 失效，底层同步请求返回后再安全销毁旧 handle。
    func connect(clusterID: PersistentIdentifier, configuration: KafkaConnectionConfiguration) async {
        let bootstrapServers = configuration.bootstrapServers.trimmingCharacters(in: .whitespacesAndNewlines)
        invalidateConnectionAttempt(for: clusterID)
        cancelConsumerGroupSummaryEnrichment(for: clusterID)
        clients.removeValue(forKey: clusterID)
        guard !bootstrapServers.isEmpty else {
            replaceState(
                for: clusterID,
                with: ClusterRuntimeState(
                    status: .failed(LanguageManager.shared.string("error.bootstrapRequired")),
                    requestGeneration: nextGeneration(for: clusterID)
                )
            )
            return
        }

        let generation = nextGeneration(for: clusterID)
        let attemptID = UUID()
        connectionAttemptIDs[clusterID] = attemptID
        replaceState(
            for: clusterID,
            with: ClusterRuntimeState(status: .connecting, requestGeneration: generation)
        )
        scheduleConnectionCancelReveal(
            clusterID: clusterID,
            generation: generation,
            attemptID: attemptID
        )

        let clusterLogID = logIdentifier(for: clusterID)
        Self.logger.info("[KAFKA_CLUSTER_CONNECTION] 开始连接集群 clusterID=\(clusterLogID, privacy: .public) attemptID=\(attemptID.uuidString, privacy: .public) clientID=\(configuration.clientID, privacy: .public)")

        do {
            let client = try KafkaClient(
                config: configuration.kafkaConfig,
                timeoutMilliseconds: Int32(configuration.requestTimeoutMilliseconds)
            )
            try await connectionTester(client)

            guard isCurrentConnectionAttempt(
                clusterID: clusterID,
                generation: generation,
                attemptID: attemptID
            ) else {
                Self.logger.notice("[KAFKA_CLUSTER_CONNECTION] 已取消连接返回成功，丢弃旧句柄 clusterID=\(clusterLogID, privacy: .public) attemptID=\(attemptID.uuidString, privacy: .public)")
                return
            }

            finishConnectionAttempt(for: clusterID, attemptID: attemptID)
            clients[clusterID] = client
            replaceState(
                for: clusterID,
                with: ClusterRuntimeState(
                    status: .connected,
                    lastConnectedConfiguration: configuration,
                    requestGeneration: generation
                )
            )
            Self.logger.info("[KAFKA_CLUSTER_CONNECTION] 集群连接成功 clusterID=\(clusterLogID, privacy: .public) attemptID=\(attemptID.uuidString, privacy: .public) clientID=\(configuration.clientID, privacy: .public)")
        } catch {
            guard isCurrentConnectionAttempt(
                clusterID: clusterID,
                generation: generation,
                attemptID: attemptID
            ) else {
                Self.logger.notice("[KAFKA_CLUSTER_CONNECTION] 已取消连接返回失败，释放旧句柄 clusterID=\(clusterLogID, privacy: .public) attemptID=\(attemptID.uuidString, privacy: .public)")
                return
            }
            finishConnectionAttempt(for: clusterID, attemptID: attemptID)
            clients.removeValue(forKey: clusterID)
            replaceState(
                for: clusterID,
                with: ClusterRuntimeState(
                    status: .failed(error.localizedDescription),
                    requestGeneration: generation
                )
            )
            Self.logger.error("[KAFKA_CLUSTER_CONNECTION] 集群连接失败 clusterID=\(clusterLogID, privacy: .public) attemptID=\(attemptID.uuidString, privacy: .public) error=\(error.localizedDescription, privacy: .private)")
        }
    }

    func cancelConnection(clusterID: PersistentIdentifier) {
        guard runtimeStates[clusterID]?.status == .connecting,
              runtimeStates[clusterID]?.canCancelConnection == true,
              let attemptID = connectionAttemptIDs[clusterID] else {
            return
        }

        let generation = nextGeneration(for: clusterID)
        invalidateConnectionAttempt(for: clusterID)
        replaceState(
            for: clusterID,
            with: ClusterRuntimeState(status: .disconnected, requestGeneration: generation)
        )
        Self.logger.notice("[KAFKA_CLUSTER_CONNECTION] 用户取消连接，旧句柄永久废弃并等待原请求释放 clusterID=\(self.logIdentifier(for: clusterID), privacy: .public) attemptID=\(attemptID.uuidString, privacy: .public)")
    }

    func refreshMetadata(clusterID: PersistentIdentifier) async {
        guard let client = connectedClient(for: clusterID),
              var state = runtimeStates[clusterID],
              !state.isRefreshingMetadata else {
            return
        }

        let generation = state.requestGeneration
        let startedAt = Date()
        state.isRefreshingMetadata = true
        state.topicListError = nil
        runtimeStates[clusterID] = state

        let clusterLogID = logIdentifier(for: clusterID)
        Self.logger.info("[TOPIC_LIST_LOAD] 开始加载Topic摘要 clusterID=\(clusterLogID, privacy: .public)")

        do {
            let metadata = try await client.fetchMetadataSummary()
            guard isCurrentRequest(clusterID: clusterID, generation: generation) else { return }

            updateState(for: clusterID) { state in
                let previousBrokerIDs = Set(state.metadataSummary?.brokers.map(\.id) ?? [])
                state.metadataSummary = metadata
                state.metadataRevision &+= 1
                state.isRefreshingMetadata = false
                state.hasLoadedMetadata = true
                state.topicListError = nil
                let validNames = Set(metadata.topics.map(\.name))
                let validBrokerIDs = Set(metadata.brokers.map(\.id))
                state.topicDetailStates = state.topicDetailStates.filter { validNames.contains($0.key) }
                state.topicConsumerGroupStates = state.topicConsumerGroupStates.filter { validNames.contains($0.key) }
                state.brokerConfigurations = state.brokerConfigurations.filter { validBrokerIDs.contains($0.key) }
                state.brokerConfigurationErrors = state.brokerConfigurationErrors.filter { validBrokerIDs.contains($0.key) }
                if previousBrokerIDs != validBrokerIDs {
                    state.hasLoadedBrokerConfigurations = false
                }
            }

            let elapsedMilliseconds = Int(Date().timeIntervalSince(startedAt) * 1_000)
            Self.logger.info("[TOPIC_LIST_LOAD] Topic摘要加载完成 clusterID=\(clusterLogID, privacy: .public) topicCount=\(metadata.topics.count, privacy: .public) elapsedMs=\(elapsedMilliseconds, privacy: .public)")
        } catch {
            guard isCurrentRequest(clusterID: clusterID, generation: generation) else { return }
            updateState(for: clusterID) { state in
                state.isRefreshingMetadata = false
                state.hasLoadedMetadata = true
                state.topicListError = error.localizedDescription
            }
            Self.logger.error("[TOPIC_LIST_LOAD] Topic摘要加载失败 clusterID=\(clusterLogID, privacy: .public) error=\(error.localizedDescription, privacy: .private)")
        }
    }

    /// Overview 先复用轻量 Metadata，再独立加载 Broker 配置；配置失败不会反向清空 Topic/Broker 摘要。
    func loadClusterOverview(
        clusterID: PersistentIdentifier,
        forceRefresh: Bool = false
    ) async {
        guard let client = connectedClient(for: clusterID),
              var state = runtimeStates[clusterID],
              !state.isRefreshingClusterOverview else {
            return
        }

        let needsMetadataRefresh = forceRefresh || state.metadataSummary == nil
        guard !needsMetadataRefresh || !state.isRefreshingMetadata else { return }

        let generation = state.requestGeneration
        state.isRefreshingClusterOverview = true
        runtimeStates[clusterID] = state
        defer {
            if isCurrentClient(client, for: clusterID, generation: generation) {
                updateState(for: clusterID) { state in
                    state.isRefreshingClusterOverview = false
                }
            }
        }

        if needsMetadataRefresh {
            await refreshMetadata(clusterID: clusterID)
        }

        guard isCurrentClient(client, for: clusterID, generation: generation) else { return }

        await refreshBrokerConfigurations(
            clusterID: clusterID,
            forceRefresh: forceRefresh
        )
    }

    /// DescribeConfigs 每个请求只查询一个 Broker，最多四个并发并按返回顺序渐进发布。
    func refreshBrokerConfigurations(
        clusterID: PersistentIdentifier,
        forceRefresh: Bool = false
    ) async {
        guard let client = connectedClient(for: clusterID),
              let initialState = runtimeStates[clusterID],
              let metadata = initialState.metadataSummary,
              !initialState.isRefreshingBrokerConfigurations else {
            return
        }
        if initialState.hasLoadedBrokerConfigurations && !forceRefresh {
            return
        }

        let generation = initialState.requestGeneration
        let metadataRevision = initialState.metadataRevision
        let brokerIDs = metadata.brokers.map(\.id).sorted()
        let clusterLogID = logIdentifier(for: clusterID)
        updateState(for: clusterID) { state in
            state.isRefreshingBrokerConfigurations = true
            state.brokerConfigurationErrors = [:]
            if forceRefresh {
                state.hasLoadedBrokerConfigurations = false
            }
        }
        defer {
            if isCurrentClient(client, for: clusterID, generation: generation) {
                updateState(for: clusterID) { state in
                    state.isRefreshingBrokerConfigurations = false
                }
            }
        }
        Self.logger.info("[BROKER_CONFIG_LOAD] 开始加载全部Broker配置 clusterID=\(clusterLogID, privacy: .public) brokerCount=\(brokerIDs.count, privacy: .public)")

        let concurrencyLimit = 4
        for batchStart in stride(from: 0, to: brokerIDs.count, by: concurrencyLimit) {
            guard isCurrentBrokerConfigurationRequest(
                client: client,
                clusterID: clusterID,
                generation: generation,
                metadataRevision: metadataRevision
            ) else { return }
            let batchEnd = min(batchStart + concurrencyLimit, brokerIDs.count)
            let batch = Array(brokerIDs[batchStart ..< batchEnd])

            await withTaskGroup(of: (Int32, Result<KafkaBrokerConfiguration, Error>).self) { group in
                for brokerID in batch {
                    group.addTask {
                        do {
                            return (brokerID, .success(try await client.fetchBrokerConfiguration(brokerID: brokerID)))
                        } catch {
                            return (brokerID, .failure(error))
                        }
                    }
                }

                for await (brokerID, result) in group {
                    guard isCurrentBrokerConfigurationRequest(
                        client: client,
                        clusterID: clusterID,
                        generation: generation,
                        metadataRevision: metadataRevision
                    ) else { continue }
                    switch result {
                    case let .success(configuration):
                        updateState(for: clusterID) { state in
                            state.brokerConfigurations[brokerID] = configuration
                            state.brokerConfigurationErrors.removeValue(forKey: brokerID)
                        }
                        Self.logger.info("[BROKER_CONFIG_LOAD] 单个Broker配置加载完成 clusterID=\(clusterLogID, privacy: .public) brokerID=\(brokerID, privacy: .public) entryCount=\(configuration.entries.count, privacy: .public)")
                    case let .failure(error):
                        updateState(for: clusterID) { state in
                            state.brokerConfigurationErrors[brokerID] = error.localizedDescription
                        }
                        Self.logger.warning("[BROKER_CONFIG_LOAD] 单个Broker配置加载失败，继续处理其他Broker clusterID=\(clusterLogID, privacy: .public) brokerID=\(brokerID, privacy: .public) error=\(error.localizedDescription, privacy: .private)")
                    }
                }
            }
        }

        guard isCurrentBrokerConfigurationRequest(
            client: client,
            clusterID: clusterID,
            generation: generation,
            metadataRevision: metadataRevision
        ) else { return }
        updateState(for: clusterID) { state in
            state.hasLoadedBrokerConfigurations = true
        }
        let failureCount = runtimeStates[clusterID]?.brokerConfigurationErrors.count ?? 0
        Self.logger.info("[BROKER_CONFIG_LOAD] 全部Broker配置加载结束 clusterID=\(clusterLogID, privacy: .public) successCount=\(brokerIDs.count - failureCount, privacy: .public) failureCount=\(failureCount, privacy: .public)")
    }

    func loadTopicDetail(
        clusterID: PersistentIdentifier,
        topicName: String,
        forceRefresh: Bool = false
    ) async {
        guard let client = connectedClient(for: clusterID),
              let state = runtimeStates[clusterID] else {
            return
        }

        let currentState = state.topicDetailStates[topicName] ?? .idle
        if !forceRefresh {
            switch currentState {
            case .loaded, .loading:
                return
            case .idle, .failed:
                break
            }
        } else if currentState.isLoading {
            return
        }

        let generation = state.requestGeneration
        let previous = currentState.value
        updateState(for: clusterID) { state in
            state.topicDetailStates[topicName] = .loading(previous: previous)
        }

        let clusterLogID = logIdentifier(for: clusterID)
        let startedAt = Date()
        Self.logger.info("[TOPIC_DETAIL_LOAD] 开始加载Topic详情 clusterID=\(clusterLogID, privacy: .public) topic=\(topicName, privacy: .public) forceRefresh=\(forceRefresh, privacy: .public)")

        do {
            let topic = try await client.fetchTopicDetail(name: topicName)
            guard isCurrentRequest(clusterID: clusterID, generation: generation) else { return }
            updateState(for: clusterID) { state in
                state.topicDetailStates[topicName] = .loaded(topic)
            }

            let elapsedMilliseconds = Int(Date().timeIntervalSince(startedAt) * 1_000)
            Self.logger.info("[TOPIC_DETAIL_LOAD] Topic详情加载完成 clusterID=\(clusterLogID, privacy: .public) topic=\(topicName, privacy: .public) partitionCount=\(topic.partitions.count, privacy: .public) elapsedMs=\(elapsedMilliseconds, privacy: .public)")
        } catch {
            guard isCurrentRequest(clusterID: clusterID, generation: generation) else { return }
            updateState(for: clusterID) { state in
                state.topicDetailStates[topicName] = .failed(
                    message: error.localizedDescription,
                    previous: previous
                )
            }
            Self.logger.error("[TOPIC_DETAIL_LOAD] Topic详情加载失败 clusterID=\(clusterLogID, privacy: .public) topic=\(topicName, privacy: .public) error=\(error.localizedDescription, privacy: .private)")
        }
    }

    func refreshConsumerGroups(clusterID: PersistentIdentifier) async {
        guard let client = connectedClient(for: clusterID),
              var state = runtimeStates[clusterID],
              !state.isRefreshingConsumerGroups else {
            return
        }

        let generation = state.requestGeneration
        let startedAt = Date()
        state.isRefreshingConsumerGroups = true
        state.consumerGroupListError = nil
        runtimeStates[clusterID] = state

        let clusterLogID = logIdentifier(for: clusterID)
        Self.logger.info("[GROUP_LIST_LOAD] 开始加载消费者组摘要 clusterID=\(clusterLogID, privacy: .public)")

        do {
            let groups = try await client.fetchConsumerGroupSummaries()
            guard isCurrentRequest(clusterID: clusterID, generation: generation) else { return }
            let summaryRevision = (runtimeStates[clusterID]?.consumerGroupSummaryRevision ?? 0) &+ 1

            updateState(for: clusterID) { state in
                state.consumerGroupSummaries = groups
                state.isRefreshingConsumerGroups = false
                state.hasLoadedConsumerGroups = true
                state.consumerGroupListError = nil
                state.consumerGroupSummaryRevision = summaryRevision
                let validGroupIDs = Set(groups.map(\.groupID))
                state.consumerGroupDetailStates = state.consumerGroupDetailStates.filter { validGroupIDs.contains($0.key) }
            }

            let elapsedMilliseconds = Int(Date().timeIntervalSince(startedAt) * 1_000)
            Self.logger.info("[GROUP_LIST_LOAD] 消费者组摘要加载完成 clusterID=\(clusterLogID, privacy: .public) groupCount=\(groups.count, privacy: .public) elapsedMs=\(elapsedMilliseconds, privacy: .public)")
            scheduleConsumerGroupSummaryEnrichment(
                groups: groups,
                client: client,
                clusterID: clusterID,
                generation: generation,
                summaryRevision: summaryRevision
            )
        } catch {
            guard isCurrentRequest(clusterID: clusterID, generation: generation) else { return }
            updateState(for: clusterID) { state in
                state.isRefreshingConsumerGroups = false
                state.hasLoadedConsumerGroups = true
                state.consumerGroupListError = error.localizedDescription
            }
            Self.logger.error("[GROUP_LIST_LOAD] 消费者组摘要加载失败 clusterID=\(clusterLogID, privacy: .public) error=\(error.localizedDescription, privacy: .private)")
        }
    }

    func loadConsumerGroupDetail(
        clusterID: PersistentIdentifier,
        groupID: String,
        forceRefresh: Bool = false
    ) async {
        guard let client = connectedClient(for: clusterID),
              let state = runtimeStates[clusterID] else {
            return
        }

        let currentState = state.consumerGroupDetailStates[groupID] ?? .idle
        if !forceRefresh {
            switch currentState {
            case .loaded, .loading:
                return
            case .idle, .failed:
                break
            }
        } else if currentState.isLoading {
            return
        }

        let generation = state.requestGeneration
        let previous = currentState.value
        updateState(for: clusterID) { state in
            state.consumerGroupDetailStates[groupID] = .loading(previous: previous)
        }

        let clusterLogID = logIdentifier(for: clusterID)
        let startedAt = Date()
        Self.logger.info("[GROUP_DETAIL_LOAD] 开始加载消费者组详情 clusterID=\(clusterLogID, privacy: .public) groupID=\(groupID, privacy: .public) forceRefresh=\(forceRefresh, privacy: .public)")

        do {
            let group = try await client.fetchConsumerGroupDetail(groupID: groupID)
            guard isCurrentRequest(clusterID: clusterID, generation: generation) else { return }
            updateState(for: clusterID) { state in
                state.consumerGroupDetailStates[groupID] = .loaded(group)
            }

            let elapsedMilliseconds = Int(Date().timeIntervalSince(startedAt) * 1_000)
            Self.logger.info("[GROUP_DETAIL_LOAD] 消费者组详情加载完成 clusterID=\(clusterLogID, privacy: .public) groupID=\(groupID, privacy: .public) memberCount=\(group.members.count, privacy: .public) partitionCount=\(group.partitionStatuses.count, privacy: .public) elapsedMs=\(elapsedMilliseconds, privacy: .public)")
        } catch {
            guard isCurrentRequest(clusterID: clusterID, generation: generation) else { return }
            updateState(for: clusterID) { state in
                state.consumerGroupDetailStates[groupID] = .failed(
                    message: error.localizedDescription,
                    previous: previous
                )
            }
            Self.logger.error("[GROUP_DETAIL_LOAD] 消费者组详情加载失败 clusterID=\(clusterLogID, privacy: .public) groupID=\(groupID, privacy: .public) error=\(error.localizedDescription, privacy: .private)")
        }
    }

    /// Topic 与消费者组之间没有可分页的反向索引，只在用户打开面板时扫描消费者组详情。
    /// 每批最多并发四个请求，并在发现匹配组后立即发布，从而让界面持续显示已经取得的数据。
    func loadTopicConsumerGroups(
        clusterID: PersistentIdentifier,
        topicName: String,
        forceRefresh: Bool = false
    ) async {
        guard let client = connectedClient(for: clusterID),
              let initialState = runtimeStates[clusterID] else {
            return
        }

        let currentLoadState = initialState.topicConsumerGroupStates[topicName] ?? .idle
        if !forceRefresh {
            switch currentLoadState {
            case .loaded, .loading:
                return
            case .idle, .failed:
                break
            }
        } else if currentLoadState.isLoading {
            return
        }

        let generation = initialState.requestGeneration
        let previous = currentLoadState.value
        updateState(for: clusterID) { state in
            state.topicConsumerGroupStates[topicName] = .loading(previous: previous)
        }

        if !initialState.hasLoadedConsumerGroups ||
            (initialState.consumerGroupSummaries.isEmpty && initialState.consumerGroupListError != nil) {
            do {
                let groups = try await client.fetchConsumerGroupSummaries()
                guard isCurrentClient(client, for: clusterID, generation: generation) else { return }
                let summaryRevision = (runtimeStates[clusterID]?.consumerGroupSummaryRevision ?? 0) &+ 1
                updateState(for: clusterID) { state in
                    state.consumerGroupSummaries = groups
                    state.hasLoadedConsumerGroups = true
                    state.consumerGroupListError = nil
                    state.consumerGroupSummaryRevision = summaryRevision
                    let validGroupIDs = Set(groups.map(\.groupID))
                    state.consumerGroupDetailStates = state.consumerGroupDetailStates.filter {
                        validGroupIDs.contains($0.key)
                    }
                }
                scheduleConsumerGroupSummaryEnrichment(
                    groups: groups,
                    client: client,
                    clusterID: clusterID,
                    generation: generation,
                    summaryRevision: summaryRevision
                )
            } catch {
                guard isCurrentClient(client, for: clusterID, generation: generation) else { return }
                updateState(for: clusterID) { state in
                    state.hasLoadedConsumerGroups = true
                    state.consumerGroupListError = error.localizedDescription
                    state.topicConsumerGroupStates[topicName] = .failed(
                        message: error.localizedDescription,
                        previous: previous
                    )
                }
                return
            }
        }

        guard let state = runtimeStates[clusterID],
              isCurrentClient(client, for: clusterID, generation: generation) else {
            return
        }

        var matchedGroups = forceRefresh ? [] : (previous ?? [])

        if state.consumerGroupSummaries.isEmpty, let listError = state.consumerGroupListError {
            updateState(for: clusterID) { state in
                state.topicConsumerGroupStates[topicName] = .failed(
                    message: listError,
                    previous: previous
                )
            }
            return
        }

        let summaries = state.consumerGroupSummaries
        var summariesToLoad: [KafkaConsumerGroupSummary] = []
        var failedGroupCount = 0

        for summary in summaries {
            if !forceRefresh,
               let cachedGroup = state.consumerGroupDetailStates[summary.groupID]?.value {
                if Self.group(cachedGroup, consumes: topicName) {
                    Self.appendUnique(summary, to: &matchedGroups)
                }
            } else {
                summariesToLoad.append(summary)
            }
        }

        publishTopicConsumerGroups(
            forceRefresh ? (previous ?? []) : matchedGroups,
            clusterID: clusterID,
            topicName: topicName,
            generation: generation,
            isLoading: !summariesToLoad.isEmpty
        )

        let concurrencyLimit = 4
        for batchStart in stride(from: 0, to: summariesToLoad.count, by: concurrencyLimit) {
            guard isCurrentClient(client, for: clusterID, generation: generation) else { return }
            let batchEnd = min(batchStart + concurrencyLimit, summariesToLoad.count)
            let batch = Array(summariesToLoad[batchStart ..< batchEnd])

            await withTaskGroup(of: (KafkaConsumerGroupSummary, Result<KafkaConsumerGroup, Error>).self) { group in
                for summary in batch {
                    group.addTask {
                        do {
                            return (summary, .success(try await client.fetchConsumerGroupDetail(groupID: summary.groupID)))
                        } catch {
                            return (summary, .failure(error))
                        }
                    }
                }

                for await (summary, result) in group {
                    guard isCurrentClient(client, for: clusterID, generation: generation) else { continue }
                    switch result {
                    case let .success(detail):
                        updateState(for: clusterID) { state in
                            state.consumerGroupDetailStates[summary.groupID] = .loaded(detail)
                        }
                        if Self.group(detail, consumes: topicName) {
                            Self.appendUnique(summary, to: &matchedGroups)
                            publishTopicConsumerGroups(
                                forceRefresh && matchedGroups.isEmpty ? (previous ?? []) : matchedGroups,
                                clusterID: clusterID,
                                topicName: topicName,
                                generation: generation,
                                isLoading: true
                            )
                        }
                    case let .failure(error):
                        failedGroupCount += 1
                        updateState(for: clusterID) { state in
                            state.consumerGroupDetailStates[summary.groupID] = .failed(
                                message: error.localizedDescription,
                                previous: state.consumerGroupDetailStates[summary.groupID]?.value
                            )
                        }
                    }
                }
            }
        }

        guard isCurrentClient(client, for: clusterID, generation: generation) else { return }
        let sortedMatches = matchedGroups.sorted {
            $0.groupID.localizedStandardCompare($1.groupID) == .orderedAscending
        }
        updateState(for: clusterID) { state in
            if failedGroupCount > 0 {
                state.topicConsumerGroupStates[topicName] = .failed(
                    message: LanguageManager.shared.string("topic.consumerGroups.partialFailure", failedGroupCount),
                    previous: sortedMatches
                )
            } else {
                state.topicConsumerGroupStates[topicName] = .loaded(sortedMatches)
            }
        }
    }

    func loadConsumerGroupTopics(
        clusterID: PersistentIdentifier
    ) async throws -> [KafkaTopicSummary] {
        guard let client = connectedClient(for: clusterID),
              let state = runtimeStates[clusterID] else {
            throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.clusterNotConnected"))
        }

        if let metadata = state.metadataSummary {
            return businessTopics(from: metadata)
        }

        let generation = state.requestGeneration
        let metadata = try await client.fetchMetadataSummary()
        guard isCurrentRequest(clusterID: clusterID, generation: generation) else {
            throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.clusterNotConnected"))
        }

        updateState(for: clusterID) { state in
            state.metadataSummary = metadata
            state.hasLoadedMetadata = true
            state.topicListError = nil
        }
        return businessTopics(from: metadata)
    }

    func createConsumerGroup(
        clusterID: PersistentIdentifier,
        request: KafkaConsumerGroupCreationRequest
    ) async throws -> KafkaConsumerGroupCreationResult {
        guard let client = connectedClient(for: clusterID),
              let state = runtimeStates[clusterID] else {
            throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.clusterNotConnected"))
        }

        if state.consumerGroupSummaries.contains(where: { $0.groupID == request.groupID }) {
            throw KafkaClientError.operationFailed(
                LanguageManager.shared.string("createConsumerGroup.validation.duplicateGroup", request.groupID)
            )
        }

        let generation = state.requestGeneration
        Self.logger.info("[CREATE_CONSUMER_GROUP] 开始创建消费者组 groupID=\(request.groupID, privacy: .public) topicCount=\(request.topics.count, privacy: .public) initialPosition=\(request.initialPosition.rawValue, privacy: .public)")

        let strategy: KafkaConsumerGroupCreationStrategy
        do {
            strategy = try await client.createConsumerGroup(request: request)
        } catch {
            Self.logger.error("[CREATE_CONSUMER_GROUP] 创建失败 groupID=\(request.groupID, privacy: .public) stage=initializeOffsets error=\(error.localizedDescription, privacy: .private)")
            await refreshConsumerGroups(clusterID: clusterID)
            throw error
        }

        Self.logger.info("[CREATE_CONSUMER_GROUP] Offset初始化成功 groupID=\(request.groupID, privacy: .public) strategy=\(strategy.rawValue, privacy: .public)")

        var lastRefreshError: Error?
        for attempt in 1 ... 3 {
            do {
                let summaries = try await client.fetchConsumerGroupSummaries()
                guard isCurrentRequest(clusterID: clusterID, generation: generation) else {
                    throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.clusterNotConnected"))
                }
                let summaryRevision = (runtimeStates[clusterID]?.consumerGroupSummaryRevision ?? 0) &+ 1

                updateState(for: clusterID) { state in
                    state.consumerGroupSummaries = summaries
                    state.hasLoadedConsumerGroups = true
                    state.consumerGroupListError = nil
                    state.consumerGroupSummaryRevision = summaryRevision
                    let validGroupIDs = Set(summaries.map(\.groupID))
                    state.consumerGroupDetailStates = state.consumerGroupDetailStates.filter {
                        validGroupIDs.contains($0.key)
                    }
                }
                scheduleConsumerGroupSummaryEnrichment(
                    groups: summaries,
                    client: client,
                    clusterID: clusterID,
                    generation: generation,
                    summaryRevision: summaryRevision
                )

                if summaries.contains(where: { $0.groupID == request.groupID }) {
                    Self.logger.info("[CREATE_CONSUMER_GROUP] 创建完成 groupID=\(request.groupID, privacy: .public) strategy=\(strategy.rawValue, privacy: .public) refreshAttempt=\(attempt, privacy: .public)")
                    return .created(groupID: request.groupID, strategy: strategy)
                }

                lastRefreshError = KafkaClientError.operationFailed(
                    LanguageManager.shared.string("error.consumerGroupNotFoundAfterRefresh", request.groupID)
                )
            } catch {
                lastRefreshError = error
                Self.logger.warning("[CREATE_CONSUMER_GROUP] 创建后刷新摘要失败 groupID=\(request.groupID, privacy: .public) refreshAttempt=\(attempt, privacy: .public) error=\(error.localizedDescription, privacy: .private)")
            }

            guard attempt < 3, !Task.isCancelled else { break }
            do {
                try await Task.sleep(for: .milliseconds(250))
            } catch {
                Self.logger.notice("[CREATE_CONSUMER_GROUP] 刷新重试已取消 groupID=\(request.groupID, privacy: .public)")
                break
            }
        }

        let refreshMessage = lastRefreshError?.localizedDescription ??
            LanguageManager.shared.string("error.consumerGroupNotFoundAfterRefresh", request.groupID)
        Self.logger.warning("[CREATE_CONSUMER_GROUP] 已创建但摘要暂未刷新 groupID=\(request.groupID, privacy: .public) strategy=\(strategy.rawValue, privacy: .public) error=\(refreshMessage, privacy: .private)")
        return .createdNeedsRefresh(
            groupID: request.groupID,
            strategy: strategy,
            message: LanguageManager.shared.string(
                "createConsumerGroup.successNeedsRefresh",
                request.groupID,
                refreshMessage
            )
        )
    }

    func fetchPartitionMessages(
        clusterID: PersistentIdentifier,
        topic: String,
        partition: Int32,
        count: Int,
        position: KafkaMessageFetchPosition
    ) async throws -> [KafkaMessageRecord] {
        guard let client = connectedClient(for: clusterID) else {
            throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.clusterNotConnected"))
        }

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
        guard let client = connectedClient(for: clusterID) else {
            throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.clusterNotConnected"))
        }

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
        guard let client = connectedClient(for: clusterID) else {
            throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.clusterNotConnected"))
        }

        try await client.createTopic(
            name: name,
            partitionCount: partitionCount,
            replicationFactor: replicationFactor
        )
        updateState(for: clusterID) { state in
            state.topicDetailStates.removeValue(forKey: name)
        }
        await refreshMetadata(clusterID: clusterID)
    }

    func deleteTopic(
        clusterID: PersistentIdentifier,
        topicName: String
    ) async throws {
        guard let client = connectedClient(for: clusterID) else {
            throw KafkaClientError.operationFailed(LanguageManager.shared.string("error.clusterNotConnected"))
        }

        try await client.deleteTopic(name: topicName)
        updateState(for: clusterID) { state in
            state.metadataSummary = state.metadataSummary?.removingTopic(named: topicName)
            state.topicDetailStates.removeValue(forKey: topicName)
            state.topicConsumerGroupStates.removeValue(forKey: topicName)
        }
        await refreshMetadata(clusterID: clusterID)
    }

    func disconnect(clusterID: PersistentIdentifier) {
        let generation = nextGeneration(for: clusterID)
        invalidateConnectionAttempt(for: clusterID)
        cancelConsumerGroupSummaryEnrichment(for: clusterID)
        clients.removeValue(forKey: clusterID)
        replaceState(
            for: clusterID,
            with: ClusterRuntimeState(status: .disconnected, requestGeneration: generation)
        )
        Self.logger.info("[KAFKA_CLUSTER_CONNECTION] 集群已断开 clusterID=\(self.logIdentifier(for: clusterID), privacy: .public)")
    }

    func removeClusterState(clusterID: PersistentIdentifier) {
        invalidateConnectionAttempt(for: clusterID)
        cancelConsumerGroupSummaryEnrichment(for: clusterID)
        clients.removeValue(forKey: clusterID)
        runtimeStates.removeValue(forKey: clusterID)
    }

    private func connectedClient(for clusterID: PersistentIdentifier) -> KafkaClient? {
        guard runtimeStates[clusterID]?.status == .connected else {
            return nil
        }
        return clients[clusterID]
    }

    private func scheduleConnectionCancelReveal(
        clusterID: PersistentIdentifier,
        generation: UInt64,
        attemptID: UUID
    ) {
        connectionCancelRevealTasks[clusterID]?.cancel()
        let connectionCancelDelay = connectionCancelDelay
        connectionCancelRevealTasks[clusterID] = Task { @MainActor [weak self] in
            do {
                try await Task.sleep(for: connectionCancelDelay)
            } catch {
                return
            }

            guard let self,
                  self.isCurrentConnectionAttempt(
                    clusterID: clusterID,
                    generation: generation,
                    attemptID: attemptID
                  ) else {
                return
            }
            self.updateState(for: clusterID) { state in
                state.canCancelConnection = true
            }
            self.connectionCancelRevealTasks.removeValue(forKey: clusterID)
            Self.logger.info("[KAFKA_CLUSTER_CONNECTION] 连接超过一秒，开放取消操作 clusterID=\(self.logIdentifier(for: clusterID), privacy: .public) attemptID=\(attemptID.uuidString, privacy: .public)")
        }
    }

    private func isCurrentConnectionAttempt(
        clusterID: PersistentIdentifier,
        generation: UInt64,
        attemptID: UUID
    ) -> Bool {
        runtimeStates[clusterID]?.requestGeneration == generation &&
            runtimeStates[clusterID]?.status == .connecting &&
            connectionAttemptIDs[clusterID] == attemptID
    }

    private func finishConnectionAttempt(for clusterID: PersistentIdentifier, attemptID: UUID) {
        guard connectionAttemptIDs[clusterID] == attemptID else { return }
        connectionAttemptIDs.removeValue(forKey: clusterID)
        connectionCancelRevealTasks.removeValue(forKey: clusterID)?.cancel()
    }

    private func invalidateConnectionAttempt(for clusterID: PersistentIdentifier) {
        connectionAttemptIDs.removeValue(forKey: clusterID)
        connectionCancelRevealTasks.removeValue(forKey: clusterID)?.cancel()
    }

    /// ListConsumerGroups 先完成首屏发布，随后用串行 Describe 渐进补全旧 Broker 缺失的状态和类型。
    private func scheduleConsumerGroupSummaryEnrichment(
        groups: [KafkaConsumerGroupSummary],
        client: KafkaClient,
        clusterID: PersistentIdentifier,
        generation: UInt64,
        summaryRevision: UInt64
    ) {
        cancelConsumerGroupSummaryEnrichment(for: clusterID)
        guard !groups.isEmpty else { return }

        consumerGroupSummaryEnrichmentTasks[clusterID] = Task(priority: .utility) { @MainActor [weak self, client] in
            guard let self else { return }
            await self.enrichConsumerGroupSummaries(
                groups.sorted { $0.groupID.localizedStandardCompare($1.groupID) == .orderedAscending },
                client: client,
                clusterID: clusterID,
                generation: generation,
                summaryRevision: summaryRevision
            )
        }
    }

    /// 每次只向 Broker 发送一个 Describe；单组失败不影响列表，也不阻断后续组继续补全。
    private func enrichConsumerGroupSummaries(
        _ groups: [KafkaConsumerGroupSummary],
        client: KafkaClient,
        clusterID: PersistentIdentifier,
        generation: UInt64,
        summaryRevision: UInt64
    ) async {
        let clusterLogID = logIdentifier(for: clusterID)
        var successCount = 0
        var failureCount = 0
        Self.logger.info("[GROUP_LIST_LOAD] 开始渐进补全消费者组摘要 clusterID=\(clusterLogID, privacy: .public) groupCount=\(groups.count, privacy: .public) revision=\(summaryRevision, privacy: .public)")

        for group in groups {
            guard !Task.isCancelled,
                  isCurrentConsumerGroupSummaryRevision(
                    client: client,
                    clusterID: clusterID,
                    generation: generation,
                    summaryRevision: summaryRevision
                  ) else {
                Self.logger.notice("[GROUP_LIST_LOAD] 消费者组摘要补全已取消 clusterID=\(clusterLogID, privacy: .public) successCount=\(successCount, privacy: .public) failureCount=\(failureCount, privacy: .public) revision=\(summaryRevision, privacy: .public)")
                return
            }

            Self.logger.debug("[GROUP_LIST_LOAD] 开始补全单个消费者组摘要 clusterID=\(clusterLogID, privacy: .public) groupID=\(group.groupID, privacy: .public) revision=\(summaryRevision, privacy: .public)")
            do {
                let description = try await client.describeConsumerGroupSummary(groupID: group.groupID)
                guard !Task.isCancelled,
                      isCurrentConsumerGroupSummaryRevision(
                        client: client,
                        clusterID: clusterID,
                        generation: generation,
                        summaryRevision: summaryRevision
                      ) else {
                    Self.logger.notice("[GROUP_LIST_LOAD] 单组Describe结果已过期，停止摘要补全 clusterID=\(clusterLogID, privacy: .public) groupID=\(group.groupID, privacy: .public) revision=\(summaryRevision, privacy: .public)")
                    return
                }

                updateState(for: clusterID) { state in
                    guard let index = state.consumerGroupSummaries.firstIndex(where: { $0.groupID == group.groupID }) else {
                        return
                    }
                    state.consumerGroupSummaries[index] =
                        state.consumerGroupSummaries[index].mergingDescription(description)
                }
                successCount += 1
                Self.logger.info("[GROUP_LIST_LOAD] 单个消费者组摘要补全完成 clusterID=\(clusterLogID, privacy: .public) groupID=\(group.groupID, privacy: .public) state=\(description.state, privacy: .public) type=\(description.type, privacy: .public) revision=\(summaryRevision, privacy: .public)")
            } catch {
                failureCount += 1
                Self.logger.warning("[GROUP_LIST_LOAD] 单个消费者组摘要补全失败，继续处理后续组 clusterID=\(clusterLogID, privacy: .public) groupID=\(group.groupID, privacy: .public) revision=\(summaryRevision, privacy: .public) error=\(error.localizedDescription, privacy: .private)")
            }
        }

        guard isCurrentConsumerGroupSummaryRevision(
            client: client,
            clusterID: clusterID,
            generation: generation,
            summaryRevision: summaryRevision
        ) else { return }
        consumerGroupSummaryEnrichmentTasks.removeValue(forKey: clusterID)
        Self.logger.info("[GROUP_LIST_LOAD] 消费者组摘要渐进补全结束 clusterID=\(clusterLogID, privacy: .public) successCount=\(successCount, privacy: .public) failureCount=\(failureCount, privacy: .public) revision=\(summaryRevision, privacy: .public)")
    }

    private func isCurrentConsumerGroupSummaryRevision(
        client: KafkaClient,
        clusterID: PersistentIdentifier,
        generation: UInt64,
        summaryRevision: UInt64
    ) -> Bool {
        isCurrentClient(client, for: clusterID, generation: generation) &&
            runtimeStates[clusterID]?.consumerGroupSummaryRevision == summaryRevision
    }

    private func cancelConsumerGroupSummaryEnrichment(for clusterID: PersistentIdentifier) {
        consumerGroupSummaryEnrichmentTasks.removeValue(forKey: clusterID)?.cancel()
    }

    private func replaceState(for clusterID: PersistentIdentifier, with state: ClusterRuntimeState) {
        runtimeStates[clusterID] = state
    }

    private func updateState(
        for clusterID: PersistentIdentifier,
        _ update: (inout ClusterRuntimeState) -> Void
    ) {
        guard var state = runtimeStates[clusterID] else { return }
        update(&state)
        runtimeStates[clusterID] = state
    }

    private func nextGeneration(for clusterID: PersistentIdentifier) -> UInt64 {
        (runtimeStates[clusterID]?.requestGeneration ?? 0) &+ 1
    }

    private func isCurrentRequest(clusterID: PersistentIdentifier, generation: UInt64) -> Bool {
        runtimeStates[clusterID]?.requestGeneration == generation
    }

    private func isCurrentClient(
        _ client: KafkaClient,
        for clusterID: PersistentIdentifier,
        generation: UInt64
    ) -> Bool {
        isCurrentRequest(clusterID: clusterID, generation: generation) && clients[clusterID] === client
    }

    private func isCurrentBrokerConfigurationRequest(
        client: KafkaClient,
        clusterID: PersistentIdentifier,
        generation: UInt64,
        metadataRevision: UInt64
    ) -> Bool {
        isCurrentClient(client, for: clusterID, generation: generation) &&
            runtimeStates[clusterID]?.metadataRevision == metadataRevision
    }

    private func logIdentifier(for clusterID: PersistentIdentifier) -> String {
        clusterID.storeIdentifier ?? String(describing: clusterID)
    }

    private func businessTopics(from metadata: KafkaMetadataSummary) -> [KafkaTopicSummary] {
        metadata.topics
            .filter { !$0.name.hasPrefix("__") }
            .sorted { $0.name.localizedStandardCompare($1.name) == .orderedAscending }
    }

    private func publishTopicConsumerGroups(
        _ groups: [KafkaConsumerGroupSummary],
        clusterID: PersistentIdentifier,
        topicName: String,
        generation: UInt64,
        isLoading: Bool
    ) {
        guard isCurrentRequest(clusterID: clusterID, generation: generation) else { return }
        let sortedGroups = groups.sorted {
            $0.groupID.localizedStandardCompare($1.groupID) == .orderedAscending
        }
        updateState(for: clusterID) { state in
            state.topicConsumerGroupStates[topicName] = isLoading
                ? .loading(previous: sortedGroups)
                : .loaded(sortedGroups)
        }
    }

    private static func appendUnique(
        _ summary: KafkaConsumerGroupSummary,
        to groups: inout [KafkaConsumerGroupSummary]
    ) {
        guard !groups.contains(where: { $0.groupID == summary.groupID }) else { return }
        groups.append(summary)
    }

    private static func group(_ group: KafkaConsumerGroup, consumes topicName: String) -> Bool {
        group.topics.contains(where: { $0.name == topicName }) ||
            group.partitionStatuses.contains(where: { $0.topic == topicName })
    }
}

private extension KafkaMetadataSummary {
    func removingTopic(named topicName: String) -> KafkaMetadataSummary {
        KafkaMetadataSummary(
            brokers: brokers,
            topics: topics.filter { $0.name != topicName }
        )
    }
}
