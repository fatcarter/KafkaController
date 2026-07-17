import SwiftUI

/// Topic 详情面板。详情数据由父层按选中项懒加载，避免列表首屏等待分区水位。
struct TopicPartitionDetailView: View {
    @EnvironmentObject private var languageManager: LanguageManager

    let topicName: String
    let topic: KafkaTopicInfo?
    let isProtectedTopic: Bool
    let isDetailLoading: Bool
    let detailError: String?
    let onLoadDetail: (Bool) -> Void
    let onOpenMessages: () -> Void
    let onOpenProduceMessage: () -> Void
    let onDeleteTopic: () async throws -> Void
    let topicConsumerGroupsState: AsyncLoadState<[KafkaConsumerGroupSummary]>
    let onLoadTopicConsumerGroups: (Bool) -> Void

    @State private var isDeleting = false
    @State private var deleteError: String?
    @State private var showDeleteConfirmation = false
    @State private var isShowingTopicConsumers = false

    var body: some View {
        ScrollView {
            VStack(alignment: .leading, spacing: 20) {
                header

                if let topic {
                    partitionTable(topic)
                } else if detailError != nil && !isDetailLoading {
                    detailFailureView
                } else {
                    detailPlaceholder
                }
            }
            .padding(20)
        }
        .overlay {
            if isDetailLoading && topic != nil {
                ProgressView(languageManager.string("topic.loadingDetail"))
                    .padding(18)
                    .background(.regularMaterial, in: RoundedRectangle(cornerRadius: 12))
            }
        }
        .confirmationDialog(
            languageManager.string("dialog.deleteTopic.title", topicName),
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
                topicName: topicName,
                state: topicConsumerGroupsState,
                onLoad: onLoadTopicConsumerGroups
            )
            .frame(minWidth: 900, idealWidth: 1040, minHeight: 620, idealHeight: 760)
            .presentationSizing(.fitted)
        }
    }

    private var header: some View {
        VStack(alignment: .leading, spacing: 16) {
            HStack(alignment: .top, spacing: 16) {
                VStack(alignment: .leading, spacing: 16) {
                    Text(topicName)
                        .font(.largeTitle.weight(.semibold))
                        .textSelection(.enabled)

                    if let topic {
                        HStack(spacing: 24) {
                            overviewMetric(title: languageManager.string("topic.partitions"), value: "\(topic.partitionCount)")
                            overviewMetric(title: languageManager.string("topic.leaderBrokers"), value: "\(Set(topic.partitions.map(\.leaderBrokerID)).count)")
                        }
                    } else if isDetailLoading {
                        ProgressView(languageManager.string("topic.loadingDetail"))
                            .controlSize(.small)
                    } else {
                        Label(languageManager.string("topic.detailUnavailable"), systemImage: "exclamationmark.triangle")
                            .foregroundStyle(.red)
                    }
                }

                Spacer()

                VStack(alignment: .trailing, spacing: 10) {
                    HStack(spacing: 10) {
                        Button {
                            onLoadDetail(true)
                        } label: {
                            if isDetailLoading {
                                HStack(spacing: 6) {
                                    ProgressView().controlSize(.small)
                                    Text(languageManager.string("action.refreshing"))
                                }
                            } else {
                                Label(languageManager.string("action.refresh"), systemImage: "arrow.clockwise")
                            }
                        }
                        .disabled(isDetailLoading || isDeleting)

                        Button(action: onOpenMessages) {
                            Label(languageManager.string("action.viewMessages"), systemImage: "text.line.first.and.arrowtriangle.forward")
                        }
                        .disabled(topic == nil || isDetailLoading || isDeleting)

                        Button(action: onOpenProduceMessage) {
                            Label(languageManager.string("action.produceMessage"), systemImage: "plus")
                        }
                        .disabled(topic == nil || isProtectedTopic || isDetailLoading || isDeleting)

                        if !isProtectedTopic {
                            Button { isShowingTopicConsumers = true } label: {
                                Label(languageManager.string("action.viewConsumers"), systemImage: "person.3")
                            }
                            .disabled(topic == nil || isDetailLoading)
                        }
                    }

                    Button(role: .destructive) {
                        showDeleteConfirmation = true
                    } label: {
                        if isDeleting {
                            HStack(spacing: 6) {
                                ProgressView().controlSize(.small)
                                Text(languageManager.string("action.deleting"))
                            }
                        } else {
                            Label(languageManager.string("dialog.deleteTopic.confirm"), systemImage: "trash")
                        }
                    }
                    .buttonStyle(.borderedProminent)
                    .tint(.red)
                    .disabled(topic == nil || isProtectedTopic || isDeleting || isDetailLoading)
                }
            }

            if isProtectedTopic {
                Text(languageManager.string("topic.protectedHint"))
                    .font(.subheadline)
                    .foregroundStyle(.orange)
            }

            if let detailError, topic != nil {
                HStack(spacing: 8) {
                    Text(detailError)
                        .font(.subheadline)
                        .foregroundStyle(.red)
                    Button(languageManager.string("action.retry")) { onLoadDetail(false) }
                        .buttonStyle(.borderless)
                }
            }

            if let deleteError {
                Text(deleteError)
                    .font(.subheadline)
                    .foregroundStyle(.red)
            }
        }
        .padding(24)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(.background.secondary.opacity(0.45), in: RoundedRectangle(cornerRadius: 18))
    }

    private var detailPlaceholder: some View {
        VStack(spacing: 14) {
            ProgressView()
            Text(languageManager.string("topic.loadingDetail"))
                .foregroundStyle(.secondary)
        }
        .frame(maxWidth: .infinity, minHeight: 260)
    }

    private var detailFailureView: some View {
        ContentUnavailableView {
            Label(languageManager.string("topic.detailUnavailable"), systemImage: "exclamationmark.triangle")
        } description: {
            Text(detailError ?? "")
        } actions: {
            Button(languageManager.string("action.retry")) { onLoadDetail(false) }
        }
        .frame(maxWidth: .infinity, minHeight: 260)
    }

    private func partitionTable(_ topic: KafkaTopicInfo) -> some View {
        VStack(alignment: .leading, spacing: 12) {
            Text(languageManager.string("topic.partitions"))
                .font(.title2.weight(.semibold))

            Table(sortedPartitions(topic)) {
                TableColumn(languageManager.string("table.partition")) { partition in
                    Text(String(partition.id)).font(.body.monospacedDigit())
                }
                TableColumn(languageManager.string("table.leader")) { partition in
                    Text(String(partition.leaderBrokerID)).font(.body.monospacedDigit())
                }
                TableColumn(languageManager.string("table.replicas")) { partition in
                    Text(brokerListText(partition.replicaBrokerIDs)).textSelection(.enabled)
                }
                TableColumn(languageManager.string("table.isr")) { partition in
                    Text(brokerListText(partition.inSyncReplicaBrokerIDs)).textSelection(.enabled)
                }
                TableColumn(languageManager.string("table.lowWatermark")) { partition in
                    Text(watermarkText(partition.lowWatermark)).font(.body.monospacedDigit())
                }
                TableColumn(languageManager.string("table.highWatermark")) { partition in
                    Text(watermarkText(partition.highWatermark)).font(.body.monospacedDigit())
                }
            }
            .frame(minHeight: tableHeight(topic))
        }
    }

    private func sortedPartitions(_ topic: KafkaTopicInfo) -> [KafkaPartitionInfo] {
        topic.partitions.sorted { $0.id < $1.id }
    }

    private func tableHeight(_ topic: KafkaTopicInfo) -> CGFloat {
        CGFloat(max(3, topic.partitions.count)) * 42 + 56
    }

    private func overviewMetric(title: String, value: String) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            Text(title).font(.subheadline).foregroundStyle(.secondary)
            Text(value).font(.title3.weight(.semibold))
        }
    }

    private func watermarkText(_ value: Int64?) -> String { value.map(String.init) ?? "-" }

    private func brokerListText(_ brokerIDs: [Int32]) -> String {
        brokerIDs.isEmpty ? "-" : brokerIDs.map(String.init).joined(separator: ", ")
    }

    private func deleteTopic() {
        deleteError = nil
        isDeleting = true
        Task {
            do {
                try await onDeleteTopic()
            } catch {
                await MainActor.run { deleteError = error.localizedDescription }
            }
            await MainActor.run { isDeleting = false }
        }
    }
}

private struct TopicConsumerGroupsSheet: View {
    @EnvironmentObject private var languageManager: LanguageManager
    let topicName: String
    let state: AsyncLoadState<[KafkaConsumerGroupSummary]>
    let onLoad: (Bool) -> Void

    var body: some View {
        NavigationStack {
            Group {
                if let groups = state.value, !groups.isEmpty {
                    VStack(alignment: .leading, spacing: 8) {
                        if let error = state.errorMessage {
                            Label(error, systemImage: "exclamationmark.triangle")
                                .foregroundStyle(.orange)
                                .padding(.horizontal)
                        }
                        List {
                            ForEach(groups.sorted { $0.groupID.localizedStandardCompare($1.groupID) == .orderedAscending }, id: \.groupID) { group in
                                VStack(alignment: .leading, spacing: 6) {
                                    Text(group.groupID).font(.headline)
                                    HStack(spacing: 8) {
                                        statusBadge(for: ConsumerGroupDisplayStatus(kafkaState: group.state))
                                        Text(group.type).font(.subheadline).foregroundStyle(.secondary)
                                    }
                                }
                                .padding(.vertical, 4)
                            }
                        }
                    }
                } else if state.isLoading {
                    ProgressView(languageManager.string("consumers.refreshingSidebar"))
                        .frame(maxWidth: .infinity, maxHeight: .infinity)
                } else if let error = state.errorMessage {
                    ContentUnavailableView {
                        Label(error, systemImage: "exclamationmark.triangle")
                    } description: {
                        Text(languageManager.string("state.noTopicConsumerGroups.description"))
                    } actions: {
                        Button(languageManager.string("action.retry")) { onLoad(false) }
                    }
                } else {
                    ContentUnavailableView(
                        languageManager.string("state.noTopicConsumerGroups.title"),
                        systemImage: "person.3",
                        description: Text(languageManager.string("state.noTopicConsumerGroups.description"))
                    )
                }
            }
            .navigationTitle(languageManager.string("sheet.topicConsumers.title", topicName))
            .toolbar {
                ToolbarItem(placement: .primaryAction) {
                    Button { onLoad(true) } label: {
                        state.isLoading ? AnyView(ProgressView().controlSize(.small)) : AnyView(Image(systemName: "arrow.clockwise"))
                    }
                    .disabled(state.isLoading)
                }
            }
        }
        .task { if state.value == nil && !state.isLoading { onLoad(false) } }
        .frame(maxWidth: .infinity, maxHeight: .infinity)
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
