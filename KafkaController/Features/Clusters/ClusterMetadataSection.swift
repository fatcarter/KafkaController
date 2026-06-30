import SwiftUI
import SwiftData

struct ClusterMetadataSection: View {
    @EnvironmentObject private var languageManager: LanguageManager
    let metadata: KafkaMetadata?
    let clusterID: PersistentIdentifier
    let connectionStatus: KafkaConfigurationViewModel.ClusterConnectionStatus
    let consumerGroups: [KafkaConsumerGroup]
    @Binding var topicSearchText: String
    @Binding var selectedTopicName: String?
    let isRefreshingMetadata: Bool
    let isRefreshingConsumerGroups: Bool
    let hasLoadedConsumerGroups: Bool
    let needsReconnect: Bool
    let onConnect: () -> Void
    let onRefreshTopics: () -> Void
    let onRefreshConsumerGroups: () -> Void
    let onRefreshTopic: (PersistentIdentifier, String) async throws -> KafkaTopicInfo
    let onCreateTopic: (PersistentIdentifier, String, Int32, Int16) async throws -> Void
    let onDeleteTopic: (PersistentIdentifier, String) async throws -> Void
    let onLoadTopicMessages: (PersistentIdentifier, KafkaTopicInfo, Int32?, Int, KafkaMessageFetchPosition) async throws -> [KafkaMessageRecord]
    let onProduceMessage: (PersistentIdentifier, String, Int32?, String?, String) async throws -> Void

    @State private var browsingTopic: KafkaTopicInfo?
    @State private var producingTopic: KafkaTopicInfo?
    @State private var isCreatingTopic = false
    private let detailAnimation = Animation.easeInOut(duration: 0.24)

    var body: some View {
        if connectionStatus == .connected || metadata != nil {
            VStack(alignment: .leading, spacing: 16) {
                VStack(alignment: .leading, spacing: 8) {
                    HStack(spacing: 12) {
                        TextField(languageManager.string("topics.search"), text: $topicSearchText)
                            .textFieldStyle(.roundedBorder)

                        Button(action: onRefreshTopics) {
                            if isRefreshingMetadata {
                                HStack(spacing: 6) {
                                    ProgressView()
                                        .controlSize(.small)
                                    Text(languageManager.string("action.refreshing"))
                                }
                            } else {
                                Label(languageManager.string("action.refresh"), systemImage: "arrow.clockwise")
                            }
                        }
                        .disabled(connectionStatus != .connected || isRefreshingMetadata)

                        Button {
                            isCreatingTopic = true
                        } label: {
                            Label(languageManager.string("action.createTopic"), systemImage: "plus")
                        }
                        .buttonStyle(.borderedProminent)
                        .disabled(connectionStatus != .connected || isRefreshingMetadata)
                    }

                    HStack {
                        Text(languageManager.string("topics.showing", filteredTopics.count, metadata?.topics.count ?? 0))
                            .font(.caption)
                            .foregroundStyle(.secondary)

                        if needsReconnect {
                            Text(languageManager.string("topics.metadataStale"))
                                .font(.caption)
                                .foregroundStyle(.orange)
                        }
                    }
                }
                .padding(.horizontal, 20)
                .padding(.top, 16)

                GeometryReader { geometry in
                    HStack(spacing: 0) {
                        topicSidebar
                            .frame(
                                width: selectedTopic == nil
                                    ? geometry.size.width
                                    : min(max(geometry.size.width * 0.34, 280), 360)
                            )

                        if let selectedTopic {
                            topicDetailPane(selectedTopic)
                                .frame(maxWidth: .infinity, maxHeight: .infinity)
                                .transition(.move(edge: .trailing).combined(with: .opacity))
                        } else if isRefreshingMetadata && (metadata?.topics.isEmpty ?? true) {
                            ProgressView(languageManager.string("topics.refreshingTitle"))
                                .frame(maxWidth: .infinity, maxHeight: .infinity)
                        }
                    }
                    .animation(detailAnimation, value: selectedTopicName)
                }
                .frame(maxWidth: .infinity, maxHeight: .infinity)
            }
            .onAppear {
                clearSelectionIfNeeded()
            }
            .onChange(of: topicSearchText) { _, _ in
                clearSelectionIfNeeded()
            }
            .onChange(of: metadata?.topics.map(\.name) ?? []) { _, _ in
                clearSelectionIfNeeded()
            }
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

    private var topicSidebar: some View {
        List {
            if isRefreshingMetadata && (metadata?.topics.isEmpty ?? true) {
                HStack(spacing: 8) {
                    ProgressView()
                        .controlSize(.small)
                    Text(languageManager.string("topics.refreshingSidebar"))
                        .foregroundStyle(.secondary)
                }
                .padding(.vertical, 8)
            } else {
                ForEach(filteredTopics, id: \.name) { topic in
                    Button {
                        toggleTopicSelection(topic.name)
                    } label: {
                        VStack(alignment: .leading, spacing: 4) {
                            Text(topic.name)
                                .font(.headline)
                                .foregroundStyle(.primary)
                                .lineLimit(1)

                            Text("\(topic.partitionCount) partitions")
                                .font(.subheadline)
                                .foregroundStyle(.secondary)
                        }
                        .padding(.vertical, 4)
                        .frame(maxWidth: .infinity, alignment: .leading)
                        .contentShape(Rectangle())
                    }
                    .buttonStyle(.plain)
                    .listRowBackground(
                        selectedTopicName == topic.name
                            ? Color.accentColor.opacity(0.14)
                            : Color.clear
                    )
                }
            }

            if filteredTopics.isEmpty && !(isRefreshingMetadata && (metadata?.topics.isEmpty ?? true)) {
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

    private func topicDetailPane(_ selectedTopic: KafkaTopicInfo) -> some View {
        TopicPartitionDetailView(
            topic: selectedTopic,
            isProtectedTopic: metadata?.isProtectedTopic(selectedTopic.name) ?? false,
            onOpenMessages: {
                browsingTopic = selectedTopic
            },
            onOpenProduceMessage: {
                producingTopic = selectedTopic
            },
            onRefreshTopic: {
                try await onRefreshTopic(clusterID, selectedTopic.name)
            },
            onDeleteTopic: {
                try await onDeleteTopic(clusterID, selectedTopic.name)
            },
            consumerGroups: consumerGroups,
            isRefreshingConsumerGroups: isRefreshingConsumerGroups,
            hasLoadedConsumerGroups: hasLoadedConsumerGroups,
            onRefreshConsumerGroups: onRefreshConsumerGroups
        )
        .id(selectedTopic.name)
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

    private var selectedTopic: KafkaTopicInfo? {
        guard let selectedTopicName else { return nil }
        return filteredTopics.first { $0.name == selectedTopicName }
    }

    private var filteredTopics: [KafkaTopicInfo] {
        let sortedTopics = metadata?.topics.sorted { $0.name.localizedStandardCompare($1.name) == .orderedAscending } ?? []
        let keyword = topicSearchText.trimmingCharacters(in: .whitespacesAndNewlines)

        guard !keyword.isEmpty else {
            return sortedTopics
        }

        return sortedTopics.filter { topic in
            topic.name.localizedCaseInsensitiveContains(keyword)
        }
    }

    private func toggleTopicSelection(_ topicName: String) {
        withAnimation(detailAnimation) {
            if selectedTopicName == topicName {
                selectedTopicName = nil
            } else {
                selectedTopicName = topicName
            }
        }
    }

    private func clearSelectionIfNeeded() {
        if let selectedTopicName,
           !filteredTopics.contains(where: { $0.name == selectedTopicName }) {
            self.selectedTopicName = nil
        }
    }

    private var emptyStateDescription: String {
        if topicSearchText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            return languageManager.string("state.noTopics.description")
        }

        return languageManager.string("state.noTopics.filtered")
    }

    private var metadataDescription: String {
        switch connectionStatus {
        case .disconnected:
            return languageManager.string("state.metadata.disconnected")
        case .connecting:
            return languageManager.string("state.metadata.connecting")
        case .connected:
            return languageManager.string("state.metadata.connected")
        case .failed:
            return languageManager.string("state.metadata.failed")
        }
    }
}
