import SwiftUI
import SwiftData

/// Topic 摘要列表与按需加载的 Topic 详情。
struct ClusterMetadataSection: View {
    @EnvironmentObject private var languageManager: LanguageManager

    let metadataSummary: KafkaMetadataSummary?
    let clusterID: PersistentIdentifier
    let connectionStatus: KafkaConfigurationViewModel.ClusterConnectionStatus
    @Binding var topicSearchText: String
    @Binding var selectedTopicName: String?
    let isRefreshingMetadata: Bool
    let topicListError: String?
    let needsReconnect: Bool
    let onConnect: () -> Void
    let onRefreshTopics: () -> Void
    let topicDetailStateForName: (String) -> AsyncLoadState<KafkaTopicInfo>
    let onLoadTopicDetail: (PersistentIdentifier, String, Bool) -> Void
    let onCreateTopic: (PersistentIdentifier, String, Int32, Int16) async throws -> Void
    let onDeleteTopic: (PersistentIdentifier, String) async throws -> Void
    let onLoadTopicMessages: (PersistentIdentifier, KafkaTopicInfo, Int32?, Int, KafkaMessageFetchPosition) async throws -> [KafkaMessageRecord]
    let onProduceMessage: (PersistentIdentifier, String, Int32?, String?, String) async throws -> Void
    let topicConsumerGroupsStateForTopic: (String) -> AsyncLoadState<[KafkaConsumerGroupSummary]>
    let onLoadTopicConsumerGroups: (PersistentIdentifier, String, Bool) -> Void

    @State private var browsingTopic: KafkaTopicInfo?
    @State private var producingTopic: KafkaTopicInfo?
    @State private var isCreatingTopic = false
    private let detailAnimation = Animation.easeInOut(duration: 0.24)

    var body: some View {
        if connectionStatus == .connected || metadataSummary != nil {
            VStack(alignment: .leading, spacing: 16) {
                header

                GeometryReader { geometry in
                    HStack(spacing: 0) {
                        topicSidebar
                            .frame(
                                width: selectedTopicSummary == nil
                                    ? geometry.size.width
                                    : min(max(geometry.size.width * 0.34, 280), 360)
                            )

                        if let selectedTopicSummary {
                            topicDetailPane(selectedTopicSummary)
                                .frame(maxWidth: .infinity, maxHeight: .infinity)
                                .transition(.move(edge: .trailing).combined(with: .opacity))
                        }
                    }
                    .animation(detailAnimation, value: selectedTopicName)
                }
                .frame(maxWidth: .infinity, maxHeight: .infinity)
            }
            .onAppear(perform: clearSelectionIfNeeded)
            .onChange(of: topicSearchText) { _, _ in clearSelectionIfNeeded() }
            .onChange(of: topicSummaries.map(\.name)) { _, _ in clearSelectionIfNeeded() }
            .sheet(isPresented: $isCreatingTopic) {
                CreateTopicSheet { name, partitionCount, replicationFactor in
                    try await onCreateTopic(clusterID, name, partitionCount, replicationFactor)
                }
            }
        } else {
            VStack {
                Spacer()
                ContentUnavailableView {
                    Label(languageManager.string("state.noMetadata.title"), systemImage: "tray")
                } description: {
                    Text(metadataDescription)
                } actions: {
                    Button(languageManager.string("action.connectNow"), action: onConnect)
                        .disabled(connectionStatus == .connecting)
                }
                Spacer()
            }
            .frame(maxWidth: .infinity, maxHeight: .infinity)
        }
    }

    private var header: some View {
        VStack(alignment: .leading, spacing: 8) {
            HStack(spacing: 12) {
                TextField(languageManager.string("topics.search"), text: $topicSearchText)
                    .textFieldStyle(.roundedBorder)

                Button(action: onRefreshTopics) {
                    if isRefreshingMetadata {
                        HStack(spacing: 6) {
                            ProgressView().controlSize(.small)
                            Text(languageManager.string("action.refreshing"))
                        }
                    } else {
                        Label(languageManager.string("action.refresh"), systemImage: "arrow.clockwise")
                    }
                }
                .disabled(connectionStatus != .connected || isRefreshingMetadata)

                Button { isCreatingTopic = true } label: {
                    Label(languageManager.string("action.createTopic"), systemImage: "plus")
                }
                .buttonStyle(.borderedProminent)
                .disabled(connectionStatus != .connected || isRefreshingMetadata)
            }

            HStack(spacing: 10) {
                Text(languageManager.string("topics.showing", filteredTopics.count, topicSummaries.count))
                    .font(.caption)
                    .foregroundStyle(.secondary)

                if needsReconnect {
                    Text(languageManager.string("topics.metadataStale"))
                        .font(.caption)
                        .foregroundStyle(.orange)
                }

                if let topicListError {
                    Text(topicListError)
                        .font(.caption)
                        .foregroundStyle(.red)
                    Button(languageManager.string("action.retry"), action: onRefreshTopics)
                        .font(.caption)
                        .buttonStyle(.borderless)
                }
            }
        }
        .padding(.horizontal, 20)
        .padding(.top, 16)
    }

    private var topicSidebar: some View {
        List {
            if isRefreshingMetadata && topicSummaries.isEmpty {
                HStack(spacing: 8) {
                    ProgressView().controlSize(.small)
                    Text(languageManager.string("topics.refreshingSidebar"))
                        .foregroundStyle(.secondary)
                }
                .padding(.vertical, 8)
            }

            ForEach(filteredTopics, id: \.name) { topic in
                Button { toggleTopicSelection(topic.name) } label: {
                    VStack(alignment: .leading, spacing: 4) {
                        Text(topic.name)
                            .font(.headline)
                            .foregroundStyle(.primary)
                            .lineLimit(1)
                        Text(languageManager.string("topic.partitionCountSummary", topic.partitionCount))
                            .font(.subheadline)
                            .foregroundStyle(.secondary)
                    }
                    .padding(.vertical, 4)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .contentShape(Rectangle())
                }
                .buttonStyle(.plain)
                .listRowBackground(selectedTopicName == topic.name ? Color.accentColor.opacity(0.14) : Color.clear)
            }

            if filteredTopics.isEmpty && !(isRefreshingMetadata && topicSummaries.isEmpty) {
                ContentUnavailableView(
                    languageManager.string("state.noTopics.title"),
                    systemImage: "magnifyingglass",
                    description: Text(emptyStateDescription)
                )
                .frame(maxWidth: .infinity)
                .padding(.top, 40)
            }
        }
        .listStyle(.sidebar)
        .clipShape(Rectangle())
    }

    @ViewBuilder
    private func topicDetailPane(_ summary: KafkaTopicSummary) -> some View {
        let state = topicDetailStateForName(summary.name)
        TopicPartitionDetailView(
            topicName: summary.name,
            topic: state.value,
            isProtectedTopic: metadataSummary?.isProtectedTopic(summary.name) ?? summary.name.hasPrefix("__"),
            isDetailLoading: state.isLoading,
            detailError: state.errorMessage,
            onLoadDetail: { forceRefresh in onLoadTopicDetail(clusterID, summary.name, forceRefresh) },
            onOpenMessages: {
                if let topic = state.value { browsingTopic = topic }
            },
            onOpenProduceMessage: {
                if let topic = state.value { producingTopic = topic }
            },
            onDeleteTopic: {
                try await onDeleteTopic(clusterID, summary.name)
            },
            topicConsumerGroupsState: topicConsumerGroupsStateForTopic(summary.name),
            onLoadTopicConsumerGroups: { forceRefresh in
                onLoadTopicConsumerGroups(clusterID, summary.name, forceRefresh)
            }
        )
        .id(summary.name)
        .sheet(item: $browsingTopic) { topic in
            TopicMessagesSheet(topic: topic) { position, count, partition in
                try await onLoadTopicMessages(clusterID, topic, partition, count, position)
            }
        }
        .sheet(item: $producingTopic) { topic in
            ProduceMessageSheet(topic: topic) { partition, key, value in
                try await onProduceMessage(clusterID, topic.name, partition, key, value)
            }
        }
    }

    private var topicSummaries: [KafkaTopicSummary] { metadataSummary?.topics ?? [] }

    private var filteredTopics: [KafkaTopicSummary] {
        let sorted = topicSummaries.sorted { $0.name.localizedStandardCompare($1.name) == .orderedAscending }
        let keyword = topicSearchText.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !keyword.isEmpty else { return sorted }
        return sorted.filter { $0.name.localizedCaseInsensitiveContains(keyword) }
    }

    private var selectedTopicSummary: KafkaTopicSummary? {
        guard let selectedTopicName else { return nil }
        return filteredTopics.first { $0.name == selectedTopicName }
    }

    private func toggleTopicSelection(_ topicName: String) {
        withAnimation(detailAnimation) {
            selectedTopicName = selectedTopicName == topicName ? nil : topicName
        }
        if selectedTopicName == topicName {
            onLoadTopicDetail(clusterID, topicName, false)
        }
    }

    private func clearSelectionIfNeeded() {
        if let selectedTopicName,
           !filteredTopics.contains(where: { $0.name == selectedTopicName }) {
            self.selectedTopicName = nil
        }
    }

    private var emptyStateDescription: String {
        topicSearchText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            ? languageManager.string("state.noTopics.description")
            : languageManager.string("state.noTopics.filtered")
    }

    private var metadataDescription: String {
        switch connectionStatus {
        case .disconnected: return languageManager.string("state.metadata.disconnected")
        case .connecting: return languageManager.string("state.metadata.connecting")
        case .connected: return languageManager.string("state.metadata.connected")
        case .failed: return languageManager.string("state.metadata.failed")
        }
    }
}
