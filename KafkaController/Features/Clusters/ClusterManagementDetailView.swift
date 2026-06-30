import SwiftUI
import SwiftData

struct ClusterManagementDetailView: View {
    struct TopicsViewState {
        var searchText = ""
        var selectedTopicName: String?
    }

    struct ConsumersViewState {
        var searchText = ""
        var selectedGroupID: String?
    }

    @EnvironmentObject private var languageManager: LanguageManager
    let cluster: ClusterConfigurationRecord
    @Binding var selectedSection: ClusterDetailSection

    let connectionStatus: KafkaConfigurationViewModel.ClusterConnectionStatus
    let metadata: KafkaMetadata?
    let consumerGroups: [KafkaConsumerGroup]
    let clusterID: PersistentIdentifier
    let isRefreshingMetadata: Bool
    let isRefreshingConsumerGroups: Bool
    let hasLoadedConsumerGroups: Bool
    let needsReconnect: Bool
    let onConnect: () -> Void
    let onDisconnect: () -> Void
    let onRefreshTopics: () -> Void
    let onRefreshConsumerGroups: () -> Void
    let onRefreshTopic: (PersistentIdentifier, String) async throws -> KafkaTopicInfo
    let onRefreshConsumerGroup: (PersistentIdentifier, String) async throws -> KafkaConsumerGroup
    let onCreateTopic: (PersistentIdentifier, String, Int32, Int16) async throws -> Void
    let onDeleteTopic: (PersistentIdentifier, String) async throws -> Void
    let onLoadTopicMessages: (PersistentIdentifier, KafkaTopicInfo, Int32?, Int, KafkaMessageFetchPosition) async throws -> [KafkaMessageRecord]
    let onProduceMessage: (PersistentIdentifier, String, Int32?, String?, String) async throws -> Void
    let onEditConfiguration: () -> Void
    let onDeleteCluster: () -> Void

    @State private var topicsViewState = TopicsViewState()
    @State private var consumersViewState = ConsumersViewState()

    var body: some View {
        VStack(spacing: 0) {
            Picker(languageManager.string("section.overview"), selection: $selectedSection) {
                ForEach(ClusterDetailSection.allCases) { section in
                    Text(languageManager.string(section.localizedKey)).tag(section)
                }
            }
            .pickerStyle(.segmented)
            .frame(maxWidth: 360)
            .labelsHidden()
            .padding(.horizontal, 20)
            .padding(.top, 16)
            .padding(.bottom, 12)

            detailContent
            .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
        }
        .navigationTitle(cluster.name)
    }

    @ViewBuilder
    private var detailContent: some View {
        switch selectedSection {
        case .overview:
            ClusterOverviewSection(
                cluster: cluster,
                connectionStatus: connectionStatus,
                metadata: metadata,
                needsReconnect: needsReconnect,
                onConnect: onConnect,
                onDisconnect: onDisconnect,
                onEditConfiguration: onEditConfiguration,
                onDeleteCluster: onDeleteCluster
            )
        case .metadata:
            ClusterMetadataSection(
                metadata: metadata,
                clusterID: clusterID,
                connectionStatus: connectionStatus,
                consumerGroups: consumerGroups,
                topicSearchText: $topicsViewState.searchText,
                selectedTopicName: $topicsViewState.selectedTopicName,
                isRefreshingMetadata: isRefreshingMetadata,
                isRefreshingConsumerGroups: isRefreshingConsumerGroups,
                hasLoadedConsumerGroups: hasLoadedConsumerGroups,
                needsReconnect: needsReconnect,
                onConnect: onConnect,
                onRefreshTopics: onRefreshTopics,
                onRefreshConsumerGroups: onRefreshConsumerGroups,
                onRefreshTopic: onRefreshTopic,
                onCreateTopic: onCreateTopic,
                onDeleteTopic: onDeleteTopic,
                onLoadTopicMessages: onLoadTopicMessages,
                onProduceMessage: onProduceMessage
            )
        case .consumers:
            ClusterConsumersSection(
                consumerGroups: consumerGroups,
                clusterID: clusterID,
                connectionStatus: connectionStatus,
                groupSearchText: $consumersViewState.searchText,
                selectedGroupID: $consumersViewState.selectedGroupID,
                isRefreshingConsumerGroups: isRefreshingConsumerGroups,
                needsReconnect: needsReconnect,
                onConnect: onConnect,
                onRefreshConsumerGroups: onRefreshConsumerGroups,
                onRefreshConsumerGroup: onRefreshConsumerGroup
            )
        }
    }
}
