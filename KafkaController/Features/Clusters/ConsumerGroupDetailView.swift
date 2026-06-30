import SwiftUI

struct ConsumerGroupDetailView: View {
    @EnvironmentObject private var languageManager: LanguageManager
    @State private var group: KafkaConsumerGroup
    let onRefreshGroup: () async throws -> KafkaConsumerGroup

    @State private var displayedTopicNames: [String] = []
    @State private var topicSearchText = ""
    @State private var isLoadingTopics = false
    @State private var isRefreshing = false
    @State private var refreshError: String?
    @State private var loadingBatchTask: Task<Void, Never>?

    private let topicBatchSize = 12

    init(
        group: KafkaConsumerGroup,
        onRefreshGroup: @escaping () async throws -> KafkaConsumerGroup
    ) {
        _group = State(initialValue: group)
        self.onRefreshGroup = onRefreshGroup
    }

    var body: some View {
        ScrollView {
            VStack(alignment: .leading, spacing: 20) {
                VStack(alignment: .leading, spacing: 16) {
                    HStack(alignment: .top, spacing: 16) {
                        VStack(alignment: .leading, spacing: 16) {
                            Text(group.groupID)
                                .font(.largeTitle.weight(.semibold))
                                .textSelection(.enabled)

                            HStack(alignment: .center, spacing: 12) {
                                overviewMetric(title: languageManager.string("consumer.status"), value: languageManager.string(group.displayStatus.localizedKey), valueColor: group.displayStatus.color)
                                overviewMetric(title: languageManager.string("consumer.state"), value: group.state)
                                overviewMetric(title: languageManager.string("consumer.type"), value: group.type)
                                overviewMetric(title: languageManager.string("consumer.assignor"), value: group.partitionAssignor ?? "-")
                                overviewMetric(title: languageManager.string("consumer.members"), value: "\(group.members.count)")
                                overviewMetric(title: languageManager.string("consumer.topics"), value: "\(allTopicNames.count)")
                            }
                        }

                        Spacer()

                        Button(action: refreshGroup) {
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
                        .disabled(isRefreshing)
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

                if isLoadingTopics {
                    loadingTopicsView
                } else if group.partitionStatuses.isEmpty {
                    GroupBox(languageManager.string("consumer.topicPartitions")) {
                        Text(languageManager.string("consumer.noPartitionStatus"))
                            .foregroundStyle(.secondary)
                    }
                } else {
                    if showsTopicSearch {
                        TextField(languageManager.string("consumer.searchTopics"), text: $topicSearchText)
                            .textFieldStyle(.roundedBorder)
                    }

                    ForEach(filteredTopicNames, id: \.self) { topicName in
                        VStack(alignment: .leading, spacing: 12) {
                            Text(topicName)
                                .font(.title2.weight(.semibold))

                            Table(partitionStatuses(for: topicName)) {
                                TableColumn(languageManager.string("table.partition")) { status in
                                    Text(String(status.partition))
                                        .font(.body.monospacedDigit())
                                }
                                TableColumn(languageManager.string("table.client")) { status in
                                    Text(status.clientID ?? "-")
                                }
                                TableColumn(languageManager.string("table.host")) { status in
                                    Text(status.host ?? "-")
                                        .lineLimit(1)
                                }
                                TableColumn(languageManager.string("table.consumerID")) { status in
                                    Text(status.consumerID ?? "-")
                                        .lineLimit(1)
                                }
                                TableColumn(languageManager.string("table.committedOffset")) { status in
                                    Text(offsetText(status.committedOffset))
                                        .font(.body.monospacedDigit())
                                }
                                TableColumn(languageManager.string("table.highWatermark")) { status in
                                    Text(offsetText(status.highWatermark))
                                        .font(.body.monospacedDigit())
                                }
                                TableColumn(languageManager.string("table.lag")) { status in
                                    Text(offsetText(status.lag))
                                        .font(.body.monospacedDigit())
                                }
                            }
                            .frame(minHeight: tableHeight(for: topicName))
                        }
                        .onAppear {
                            loadMoreTopicsIfNeeded(currentTopicName: topicName)
                        }
                    }

                    if filteredTopicNames.isEmpty {
                        ContentUnavailableView(
                            languageManager.string("state.noConsumedTopics.title"),
                            systemImage: "magnifyingglass",
                            description: Text(languageManager.string("state.noConsumedTopics.filtered"))
                        )
                    }
                }
            }
            .padding(20)
        }
        .task(id: group.groupID) {
            await loadTopicsAsync(for: group)
        }
    }

    private func partitionStatuses(for topicName: String) -> [KafkaConsumerPartitionStatus] {
        group.partitionStatuses
            .filter { $0.topic == topicName }
            .sorted { lhs, rhs in lhs.partition < rhs.partition }
    }

    private func tableHeight(for topicName: String) -> CGFloat {
        CGFloat(max(3, partitionStatuses(for: topicName).count)) * 42 + 56
    }

    private func offsetText(_ value: Int64?) -> String {
        guard let value else { return "-" }
        return String(value)
    }

    private var allTopicNames: [String] {
        group.partitionStatusTopics
    }

    private var showsTopicSearch: Bool {
        allTopicNames.count > 20
    }

    private var filteredTopicNames: [String] {
        let keyword = topicSearchText.trimmingCharacters(in: .whitespacesAndNewlines)

        guard !keyword.isEmpty else {
            return displayedTopicNames
        }

        return allTopicNames.filter { topicName in
            topicName.localizedCaseInsensitiveContains(keyword)
        }
    }

    private var loadingTopicsView: some View {
        VStack(alignment: .leading, spacing: 14) {
            Text(languageManager.string("consumer.loadingTopics"))
                .font(.title2.weight(.semibold))

            ForEach(0..<3, id: \.self) { _ in
                RoundedRectangle(cornerRadius: 14)
                    .fill(.background.secondary.opacity(0.45))
                    .frame(height: 110)
                    .overlay(alignment: .leading) {
                        VStack(alignment: .leading, spacing: 10) {
                            RoundedRectangle(cornerRadius: 4)
                                .fill(.tertiary)
                                .frame(width: 160, height: 16)
                            RoundedRectangle(cornerRadius: 4)
                                .fill(.tertiary.opacity(0.8))
                                .frame(height: 12)
                            RoundedRectangle(cornerRadius: 4)
                                .fill(.tertiary.opacity(0.6))
                                .frame(height: 12)
                        }
                        .padding(18)
                    }
                    .redacted(reason: .placeholder)
            }
        }
    }

    @ViewBuilder
    private func overviewMetric(title: String, value: String, valueColor: Color = .primary) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            Text(title)
                .font(.subheadline)
                .foregroundStyle(.secondary)
            Text(value)
                .font(.title3.weight(.semibold))
                .foregroundStyle(valueColor)
        }
    }

    private func refreshGroup() {
        refreshError = nil
        isRefreshing = true
        loadingBatchTask?.cancel()

        Task {
            do {
                let refreshedGroup = try await onRefreshGroup()
                await MainActor.run {
                    group = refreshedGroup
                    isRefreshing = false
                }
                await loadTopicsAsync(for: refreshedGroup)
            } catch {
                await MainActor.run {
                    refreshError = error.localizedDescription
                    isRefreshing = false
                }
            }
        }
    }

    @MainActor
    private func loadTopicsAsync(for group: KafkaConsumerGroup) async {
        loadingBatchTask?.cancel()
        isLoadingTopics = true
        displayedTopicNames = []
        topicSearchText = ""

        await Task.yield()

        let topicNames = group.partitionStatusTopics
        let initialCount = min(topicBatchSize, topicNames.count)
        displayedTopicNames = Array(topicNames.prefix(initialCount))
        isLoadingTopics = false
    }

    private func loadMoreTopicsIfNeeded(currentTopicName: String) {
        guard topicSearchText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else { return }
        guard let currentIndex = displayedTopicNames.firstIndex(of: currentTopicName) else { return }
        guard currentIndex >= displayedTopicNames.count - 3 else { return }
        guard displayedTopicNames.count < allTopicNames.count else { return }
        guard loadingBatchTask == nil else { return }

        loadingBatchTask = Task { @MainActor in
            defer { loadingBatchTask = nil }

            try? await Task.sleep(nanoseconds: 120_000_000)
            guard !Task.isCancelled else { return }

            let nextCount = min(displayedTopicNames.count + topicBatchSize, allTopicNames.count)
            displayedTopicNames = Array(allTopicNames.prefix(nextCount))
        }
    }
}
