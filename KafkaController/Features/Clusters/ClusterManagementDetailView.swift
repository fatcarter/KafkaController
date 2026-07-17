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
    let metadataSummary: KafkaMetadataSummary?
    let brokerConfigurations: [KafkaBrokerConfiguration]
    let brokerConfigurationErrors: [Int32: String]
    let isRefreshingBrokerConfigurations: Bool
    let consumerGroups: [KafkaConsumerGroupSummary]
    let clusterID: PersistentIdentifier
    let isRefreshingMetadata: Bool
    let topicListError: String?
    let isRefreshingConsumerGroups: Bool
    let consumerGroupListError: String?
    let needsReconnect: Bool
    let canCancelConnection: Bool
    let onConnect: () -> Void
    let onDisconnect: () -> Void
    let onCancelConnection: () -> Void
    let onRegenerateClientID: () -> Void
    let onRefreshClusterOverview: () -> Void
    let onRefreshTopics: () -> Void
    let onRefreshConsumerGroups: () -> Void
    let topicDetailStateForName: (String) -> AsyncLoadState<KafkaTopicInfo>
    let onLoadTopicDetail: (PersistentIdentifier, String, Bool) -> Void
    let groupDetailStateForID: (String) -> AsyncLoadState<KafkaConsumerGroup>
    let onLoadConsumerGroupDetail: (PersistentIdentifier, String, Bool) -> Void
    let onLoadConsumerGroupTopics: (PersistentIdentifier) async throws -> [KafkaTopicSummary]
    let onCreateConsumerGroup: (PersistentIdentifier, KafkaConsumerGroupCreationRequest) async throws -> KafkaConsumerGroupCreationResult
    let onCreateTopic: (PersistentIdentifier, String, Int32, Int16) async throws -> Void
    let onDeleteTopic: (PersistentIdentifier, String) async throws -> Void
    let onLoadTopicMessages: (PersistentIdentifier, KafkaTopicInfo, Int32?, Int, KafkaMessageFetchPosition) async throws -> [KafkaMessageRecord]
    let onProduceMessage: (PersistentIdentifier, String, Int32?, String?, String) async throws -> Void
    let topicConsumerGroupsStateForTopic: (String) -> AsyncLoadState<[KafkaConsumerGroupSummary]>
    let onLoadTopicConsumerGroups: (PersistentIdentifier, String, Bool) -> Void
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
                metadataSummary: metadataSummary,
                brokerConfigurations: brokerConfigurations,
                brokerConfigurationErrors: brokerConfigurationErrors,
                isRefreshingBrokerConfigurations: isRefreshingBrokerConfigurations,
                needsReconnect: needsReconnect,
                canCancelConnection: canCancelConnection,
                onConnect: onConnect,
                onDisconnect: onDisconnect,
                onCancelConnection: onCancelConnection,
                onRegenerateClientID: onRegenerateClientID,
                onRefreshClusterOverview: onRefreshClusterOverview,
                onEditConfiguration: onEditConfiguration,
                onDeleteCluster: onDeleteCluster
            )
        case .metadata:
            ClusterMetadataSection(
                metadataSummary: metadataSummary,
                clusterID: clusterID,
                connectionStatus: connectionStatus,
                topicSearchText: $topicsViewState.searchText,
                selectedTopicName: $topicsViewState.selectedTopicName,
                isRefreshingMetadata: isRefreshingMetadata,
                topicListError: topicListError,
                needsReconnect: needsReconnect,
                onConnect: onConnect,
                onRefreshTopics: onRefreshTopics,
                topicDetailStateForName: topicDetailStateForName,
                onLoadTopicDetail: onLoadTopicDetail,
                onCreateTopic: onCreateTopic,
                onDeleteTopic: onDeleteTopic,
                onLoadTopicMessages: onLoadTopicMessages,
                onProduceMessage: onProduceMessage,
                topicConsumerGroupsStateForTopic: topicConsumerGroupsStateForTopic,
                onLoadTopicConsumerGroups: onLoadTopicConsumerGroups
            )
        case .consumers:
            ClusterConsumersSection(
                consumerGroups: consumerGroups,
                clusterID: clusterID,
                connectionStatus: connectionStatus,
                groupSearchText: $consumersViewState.searchText,
                selectedGroupID: $consumersViewState.selectedGroupID,
                isRefreshingConsumerGroups: isRefreshingConsumerGroups,
                consumerGroupListError: consumerGroupListError,
                needsReconnect: needsReconnect,
                onConnect: onConnect,
                onRefreshConsumerGroups: onRefreshConsumerGroups,
                groupDetailStateForID: groupDetailStateForID,
                onLoadConsumerGroupDetail: onLoadConsumerGroupDetail,
                onLoadConsumerGroupTopics: onLoadConsumerGroupTopics,
                onCreateConsumerGroup: onCreateConsumerGroup
            )
        }
    }
}
