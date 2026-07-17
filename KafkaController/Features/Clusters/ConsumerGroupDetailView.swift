import SwiftUI

/// Consumer Group 详情；点击 Group 后才请求成员和消费位点。
struct ConsumerGroupDetailView: View {
    @EnvironmentObject private var languageManager: LanguageManager

    let groupID: String
    let group: KafkaConsumerGroup?
    let isDetailLoading: Bool
    let detailError: String?
    let onLoadDetail: (Bool) -> Void

    @State private var topicSearchText = ""

    var body: some View {
        ScrollView {
            VStack(alignment: .leading, spacing: 20) {
                header

                if let group {
                    if group.partitionStatuses.isEmpty {
                        GroupBox(languageManager.string("consumer.topicPartitions")) {
                            Text(languageManager.string("consumer.noPartitionStatus"))
                                .foregroundStyle(.secondary)
                        }
                    } else {
                        if showsTopicSearch {
                            TextField(languageManager.string("consumer.searchTopics"), text: $topicSearchText)
                                .textFieldStyle(.roundedBorder)
                        }

                        LazyVStack(alignment: .leading, spacing: 20) {
                            ForEach(filteredTopicNames, id: \.self) { topicName in
                                topicPartitionTable(group: group, topicName: topicName)
                            }
                        }
                    }
                } else if detailError != nil && !isDetailLoading {
                    detailFailureView
                } else {
                    loadingTopicsView
                }
            }
            .padding(20)
        }
        .overlay {
            if isDetailLoading && group != nil {
                ProgressView(languageManager.string("consumer.loadingDetail"))
                    .padding(18)
                    .background(.regularMaterial, in: RoundedRectangle(cornerRadius: 12))
            }
        }
        .onChange(of: groupID) { _, _ in topicSearchText = "" }
    }

    private var header: some View {
        VStack(alignment: .leading, spacing: 16) {
            HStack(alignment: .top, spacing: 16) {
                VStack(alignment: .leading, spacing: 16) {
                    Text(groupID)
                        .font(.largeTitle.weight(.semibold))
                        .textSelection(.enabled)

                    if let group {
                        HStack(alignment: .center, spacing: 12) {
                            overviewMetric(title: languageManager.string("consumer.status"), value: languageManager.string(group.displayStatus.localizedKey), valueColor: group.displayStatus.color)
                            overviewMetric(title: languageManager.string("consumer.state"), value: group.state)
                            overviewMetric(title: languageManager.string("consumer.type"), value: group.type)
                            overviewMetric(title: languageManager.string("consumer.assignor"), value: group.partitionAssignor ?? "-")
                            overviewMetric(title: languageManager.string("consumer.members"), value: "\(group.members.count)")
                            overviewMetric(title: languageManager.string("consumer.topics"), value: "\(group.partitionStatusTopics.count)")
                        }
                    } else if isDetailLoading {
                        ProgressView(languageManager.string("consumer.loadingDetail"))
                            .controlSize(.small)
                    } else {
                        Label(languageManager.string("consumer.detailUnavailable"), systemImage: "exclamationmark.triangle")
                            .foregroundStyle(.red)
                    }
                }

                Spacer()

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
                .disabled(isDetailLoading)
            }

            if let detailError, group != nil {
                HStack(spacing: 8) {
                    Text(detailError)
                        .font(.subheadline)
                        .foregroundStyle(.red)
                    Button(languageManager.string("action.retry")) { onLoadDetail(false) }
                        .buttonStyle(.borderless)
                }
            }
        }
        .padding(24)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(.background.secondary.opacity(0.45), in: RoundedRectangle(cornerRadius: 18))
    }

    private func topicPartitionTable(group: KafkaConsumerGroup, topicName: String) -> some View {
        VStack(alignment: .leading, spacing: 12) {
            Text(topicName)
                .font(.title2.weight(.semibold))

            Table(partitionStatuses(group: group, topicName: topicName)) {
                TableColumn(languageManager.string("table.partition")) { status in
                    Text(String(status.partition)).font(.body.monospacedDigit())
                }
                TableColumn(languageManager.string("table.client")) { status in
                    Text(status.clientID ?? "-")
                }
                TableColumn(languageManager.string("table.host")) { status in
                    Text(status.host ?? "-").lineLimit(1)
                }
                TableColumn(languageManager.string("table.consumerID")) { status in
                    Text(status.consumerID ?? "-").lineLimit(1)
                }
                TableColumn(languageManager.string("table.committedOffset")) { status in
                    Text(offsetText(status.committedOffset)).font(.body.monospacedDigit())
                }
                TableColumn(languageManager.string("table.highWatermark")) { status in
                    Text(offsetText(status.highWatermark)).font(.body.monospacedDigit())
                }
                TableColumn(languageManager.string("table.lag")) { status in
                    Text(offsetText(status.lag)).font(.body.monospacedDigit())
                }
            }
            .frame(minHeight: tableHeight(group: group, topicName: topicName))
        }
    }

    private func partitionStatuses(group: KafkaConsumerGroup, topicName: String) -> [KafkaConsumerPartitionStatus] {
        group.partitionStatuses
            .filter { $0.topic == topicName }
            .sorted { $0.partition < $1.partition }
    }

    private func tableHeight(group: KafkaConsumerGroup, topicName: String) -> CGFloat {
        CGFloat(max(3, partitionStatuses(group: group, topicName: topicName).count)) * 42 + 56
    }

    private var allTopicNames: [String] { group?.partitionStatusTopics ?? [] }
    private var showsTopicSearch: Bool { allTopicNames.count > 20 }

    private var filteredTopicNames: [String] {
        let keyword = topicSearchText.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !keyword.isEmpty else { return allTopicNames }
        return allTopicNames.filter { $0.localizedCaseInsensitiveContains(keyword) }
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
                        ProgressView().padding(.leading, 18)
                    }
                    .redacted(reason: .placeholder)
            }
        }
    }

    private var detailFailureView: some View {
        ContentUnavailableView {
            Label(languageManager.string("consumer.detailUnavailable"), systemImage: "exclamationmark.triangle")
        } description: {
            Text(detailError ?? "")
        } actions: {
            Button(languageManager.string("action.retry")) { onLoadDetail(false) }
        }
        .frame(maxWidth: .infinity, minHeight: 260)
    }

    private func offsetText(_ value: Int64?) -> String { value.map(String.init) ?? "-" }

    private func overviewMetric(title: String, value: String, valueColor: Color = .primary) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            Text(title).font(.subheadline).foregroundStyle(.secondary)
            Text(value).font(.title3.weight(.semibold)).foregroundStyle(valueColor)
        }
    }
}
