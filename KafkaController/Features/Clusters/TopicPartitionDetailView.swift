import SwiftUI

struct TopicPartitionDetailView: View {
    @EnvironmentObject private var languageManager: LanguageManager
    @State private var topic: KafkaTopicInfo
    let isProtectedTopic: Bool
    let onOpenMessages: () -> Void
    let onOpenProduceMessage: () -> Void
    let onRefreshTopic: () async throws -> KafkaTopicInfo
    let onDeleteTopic: () async throws -> Void
    let consumerGroups: [KafkaConsumerGroup]
    let isRefreshingConsumerGroups: Bool
    let hasLoadedConsumerGroups: Bool
    let onRefreshConsumerGroups: () -> Void

    @State private var isRefreshing = false
    @State private var isDeleting = false
    @State private var refreshError: String?
    @State private var showDeleteConfirmation = false
    @State private var isShowingTopicConsumers = false

    init(
        topic: KafkaTopicInfo,
        isProtectedTopic: Bool,
        onOpenMessages: @escaping () -> Void,
        onOpenProduceMessage: @escaping () -> Void,
        onRefreshTopic: @escaping () async throws -> KafkaTopicInfo,
        onDeleteTopic: @escaping () async throws -> Void,
        consumerGroups: [KafkaConsumerGroup],
        isRefreshingConsumerGroups: Bool,
        hasLoadedConsumerGroups: Bool,
        onRefreshConsumerGroups: @escaping () -> Void
    ) {
        _topic = State(initialValue: topic)
        self.isProtectedTopic = isProtectedTopic
        self.onOpenMessages = onOpenMessages
        self.onOpenProduceMessage = onOpenProduceMessage
        self.onRefreshTopic = onRefreshTopic
        self.onDeleteTopic = onDeleteTopic
        self.consumerGroups = consumerGroups
        self.isRefreshingConsumerGroups = isRefreshingConsumerGroups
        self.hasLoadedConsumerGroups = hasLoadedConsumerGroups
        self.onRefreshConsumerGroups = onRefreshConsumerGroups
    }

    var body: some View {
        ScrollView {
            VStack(alignment: .leading, spacing: 20) {
                VStack(alignment: .leading, spacing: 16) {
                    HStack(alignment: .top, spacing: 16) {
                        VStack(alignment: .leading, spacing: 16) {
                            Text(topic.name)
                                .font(.largeTitle.weight(.semibold))
                                .textSelection(.enabled)

                            HStack(spacing: 24) {
                                overviewMetric(title: languageManager.string("topic.partitions"), value: "\(topic.partitionCount)")
                                overviewMetric(title: languageManager.string("topic.leaderBrokers"), value: "\(Set(topic.partitions.map(\.leaderBrokerID)).count)")
                            }
                        }

                        Spacer()

                        VStack(alignment: .trailing, spacing: 10) {
                            HStack(spacing: 10) {
                                Button(action: refreshTopic) {
                                    if isRefreshing {
                                        HStack(spacing: 6) {
                                            ProgressView()
                                                .controlSize(.small)
                                            Text(languageManager.string("action.refreshing"))
                                        }
                                    } else {
                                        Label(languageManager.string("action.refresh"), systemImage: "arrow.clockwise")
                                    }
                                }
                                .disabled(isRefreshing || isDeleting)

                                Button {
                                    onOpenMessages()
                                } label: {
                                    Label(languageManager.string("action.viewMessages"), systemImage: "text.line.first.and.arrowtriangle.forward")
                                }

                                Button {
                                    onOpenProduceMessage()
                                } label: {
                                    Label(languageManager.string("action.produceMessage"), systemImage: "plus")
                                }
                                .disabled(isProtectedTopic || isDeleting)

                                if !isProtectedTopic {
                                    Button {
                                        isShowingTopicConsumers = true
                                    } label: {
                                        Label(languageManager.string("action.viewConsumers"), systemImage: "person.3")
                                    }
                                }
                            }

                            Button(role: .destructive) {
                                showDeleteConfirmation = true
                            } label: {
                                if isDeleting {
                                    HStack(spacing: 6) {
                                        ProgressView()
                                            .controlSize(.small)
                                        Text(languageManager.string("action.deleting"))
                                    }
                                } else {
                                    Label(languageManager.string("dialog.deleteTopic.confirm"), systemImage: "trash")
                                }
                            }
                            .buttonStyle(.borderedProminent)
                            .tint(.red)
                            .disabled(isProtectedTopic || isDeleting || isRefreshing)
                        }
                    }

                    if isProtectedTopic {
                        Text(languageManager.string("topic.protectedHint"))
                            .font(.subheadline)
                            .foregroundStyle(.orange)
                    }

                    if let refreshError {
                        Text(refreshError)
                            .font(.subheadline)
                            .foregroundStyle(.red)
                    }
                }
                .padding(24)
                .frame(maxWidth: .infinity, alignment: .leading)
                .background(.background.secondary.opacity(0.45), in: RoundedRectangle(cornerRadius: 18))

                VStack(alignment: .leading, spacing: 12) {
                    Text(languageManager.string("topic.partitions"))
                        .font(.title2.weight(.semibold))

                    Table(sortedPartitions) {
                        TableColumn(languageManager.string("table.partition")) { partition in
                            Text(String(partition.id))
                                .font(.body.monospacedDigit())
                        }
                        TableColumn(languageManager.string("table.leader")) { partition in
                            Text(String(partition.leaderBrokerID))
                                .font(.body.monospacedDigit())
                        }
                        TableColumn(languageManager.string("table.replicas")) { partition in
                            Text(brokerListText(partition.replicaBrokerIDs))
                                .textSelection(.enabled)
                        }
                        TableColumn(languageManager.string("table.isr")) { partition in
                            Text(brokerListText(partition.inSyncReplicaBrokerIDs))
                                .textSelection(.enabled)
                        }
                        TableColumn(languageManager.string("table.lowWatermark")) { partition in
                            Text(watermarkText(partition.lowWatermark))
                                .font(.body.monospacedDigit())
                        }
                        TableColumn(languageManager.string("table.highWatermark")) { partition in
                            Text(watermarkText(partition.highWatermark))
                                .font(.body.monospacedDigit())
                        }
                    }
                    .frame(minHeight: tableHeight)
                }
            }
            .padding(20)
        }
        .confirmationDialog(
            languageManager.string("dialog.deleteTopic.title", topic.name),
            isPresented: $showDeleteConfirmation,
            titleVisibility: .visible
        ) {
            Button(languageManager.string("dialog.deleteTopic.confirm"), role: .destructive, action: deleteTopic)
            Button(languageManager.string("action.cancel"), role: .cancel) {}
        } message: {
            Text(languageManager.string("dialog.deleteTopic.message"))
        }
        .sheet(isPresented: $isShowingTopicConsumers) {
            TopicConsumerGroupsSheet(
                topic: topic,
                consumerGroups: consumerGroups,
                isRefreshingConsumerGroups: isRefreshingConsumerGroups,
                hasLoadedConsumerGroups: hasLoadedConsumerGroups,
                onRefreshConsumerGroups: onRefreshConsumerGroups
            )
            .frame(minWidth: 900, idealWidth: 1040, minHeight: 620, idealHeight: 760)
            .presentationSizing(.fitted)
        }
    }

    private var sortedPartitions: [KafkaPartitionInfo] {
        topic.partitions.sorted { $0.id < $1.id }
    }

    private var tableHeight: CGFloat {
        CGFloat(max(3, sortedPartitions.count)) * 42 + 56
    }

    @ViewBuilder
    private func overviewMetric(title: String, value: String) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            Text(title)
                .font(.subheadline)
                .foregroundStyle(.secondary)
            Text(value)
                .font(.title3.weight(.semibold))
        }
    }

    private func watermarkText(_ value: Int64?) -> String {
        guard let value else {
            return "-"
        }

        return String(value)
    }

    private func brokerListText(_ brokerIDs: [Int32]) -> String {
        if brokerIDs.isEmpty {
            return "-"
        }

        return brokerIDs.map(String.init).joined(separator: ", ")
    }

    private func refreshTopic() {
        refreshError = nil
        isRefreshing = true

        Task {
            do {
                let refreshedTopic = try await onRefreshTopic()
                await MainActor.run {
                    topic = refreshedTopic
                    isRefreshing = false
                }
            } catch {
                await MainActor.run {
                    refreshError = error.localizedDescription
                    isRefreshing = false
                }
            }
        }
    }

    private func deleteTopic() {
        refreshError = nil
        isDeleting = true

        Task {
            do {
                try await onDeleteTopic()
            } catch {
                await MainActor.run {
                    refreshError = error.localizedDescription
                    isDeleting = false
                }
            }
        }
    }
}

private struct TopicConsumerGroupsSheet: View {
    @EnvironmentObject private var languageManager: LanguageManager
    let topic: KafkaTopicInfo
    let consumerGroups: [KafkaConsumerGroup]
    let isRefreshingConsumerGroups: Bool
    let hasLoadedConsumerGroups: Bool
    let onRefreshConsumerGroups: () -> Void

    var body: some View {
        NavigationStack {
            Group {
                if isRefreshingConsumerGroups && !hasLoadedConsumerGroups {
                    ProgressView(languageManager.string("consumers.refreshingSidebar"))
                        .frame(maxWidth: .infinity, maxHeight: .infinity)
                } else if relatedGroups.isEmpty {
                    ContentUnavailableView(
                        languageManager.string("state.noTopicConsumerGroups.title"),
                        systemImage: "person.3",
                        description: Text(languageManager.string("state.noTopicConsumerGroups.description"))
                    )
                    .frame(maxWidth: .infinity, maxHeight: .infinity)
                } else {
                    List(relatedGroups, id: \.groupID) { group in
                        VStack(alignment: .leading, spacing: 6) {
                            Text(group.groupID)
                                .font(.headline)

                            HStack(spacing: 8) {
                                topicCountTag(group)
                                statusBadge(for: group.displayStatus)
                            }
                        }
                        .padding(.vertical, 4)
                    }
                }
            }
            .navigationTitle(languageManager.string("sheet.topicConsumers.title", topic.name))
            .toolbar {
                ToolbarItem(placement: .primaryAction) {
                    Button(action: onRefreshConsumerGroups) {
                        if isRefreshingConsumerGroups {
                            ProgressView()
                                .controlSize(.small)
                        } else {
                            Image(systemName: "arrow.clockwise")
                        }
                    }
                    .disabled(isRefreshingConsumerGroups)
                }
            }
        }
        .task {
            if !hasLoadedConsumerGroups && !isRefreshingConsumerGroups {
                onRefreshConsumerGroups()
            }
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity)
    }

    private var relatedGroups: [KafkaConsumerGroup] {
        consumerGroups
            .filter { group in
                group.topics.contains { $0.name == topic.name } ||
                group.partitionStatuses.contains { $0.topic == topic.name }
            }
            .sorted { $0.groupID.localizedStandardCompare($1.groupID) == .orderedAscending }
    }

    private func topicCountTag(_ group: KafkaConsumerGroup) -> some View {
        Text(languageManager.string("topic.consumerGroupRow", group.topics.count, group.members.count))
            .font(.subheadline)
            .foregroundStyle(.secondary)
    }

    private func statusBadge(for status: ConsumerGroupDisplayStatus) -> some View {
        Text(languageManager.string(status.localizedKey))
            .font(.caption.weight(.medium))
            .padding(.horizontal, 8)
            .padding(.vertical, 4)
            .foregroundStyle(status.color)
            .background(status.color.opacity(0.16), in: Capsule())
    }
}
