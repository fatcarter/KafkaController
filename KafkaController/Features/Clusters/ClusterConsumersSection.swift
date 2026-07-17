import SwiftUI
import SwiftData

/// Consumer Group 摘要列表与点击后懒加载的消费详情。
struct ClusterConsumersSection: View {
    @EnvironmentObject private var languageManager: LanguageManager

    let consumerGroups: [KafkaConsumerGroupSummary]
    let clusterID: PersistentIdentifier
    let connectionStatus: KafkaConfigurationViewModel.ClusterConnectionStatus
    @Binding var groupSearchText: String
    @Binding var selectedGroupID: String?
    let isRefreshingConsumerGroups: Bool
    let consumerGroupListError: String?
    let needsReconnect: Bool
    let onConnect: () -> Void
    let onRefreshConsumerGroups: () -> Void
    let groupDetailStateForID: (String) -> AsyncLoadState<KafkaConsumerGroup>
    let onLoadConsumerGroupDetail: (PersistentIdentifier, String, Bool) -> Void
    let onLoadConsumerGroupTopics: (PersistentIdentifier) async throws -> [KafkaTopicSummary]
    let onCreateConsumerGroup: (PersistentIdentifier, KafkaConsumerGroupCreationRequest) async throws -> KafkaConsumerGroupCreationResult

    @State private var isCreatingConsumerGroup = false
    private let detailAnimation = Animation.easeInOut(duration: 0.24)

    var body: some View {
        if showsConsumerGroupBrowser {
            VStack(alignment: .leading, spacing: 16) {
                header

                GeometryReader { geometry in
                    HStack(spacing: 0) {
                        consumerGroupSidebar
                            .frame(
                                width: selectedGroupSummary == nil
                                    ? geometry.size.width
                                    : min(max(geometry.size.width * 0.36, 300), 380)
                            )

                        if let selectedGroupSummary {
                            consumerGroupDetailPane(selectedGroupSummary)
                                .frame(maxWidth: .infinity, maxHeight: .infinity)
                                .transition(.move(edge: .trailing).combined(with: .opacity))
                        }
                    }
                    .animation(detailAnimation, value: selectedGroupID)
                }
                .frame(maxWidth: .infinity, maxHeight: .infinity)
            }
            .onAppear(perform: clearSelectionIfNeeded)
            .onChange(of: groupSearchText) { _, _ in clearSelectionIfNeeded() }
            .onChange(of: consumerGroups.map(\.groupID)) { _, _ in clearSelectionIfNeeded() }
            .sheet(isPresented: $isCreatingConsumerGroup) {
                CreateConsumerGroupSheet(
                    existingGroupIDs: Set(consumerGroups.map(\.groupID)),
                    onLoadTopics: { try await onLoadConsumerGroupTopics(clusterID) },
                    onCreateConsumerGroup: { request in try await onCreateConsumerGroup(clusterID, request) },
                    onSelectCreatedGroup: { groupID in
                        withAnimation(detailAnimation) { selectedGroupID = groupID }
                        onLoadConsumerGroupDetail(clusterID, groupID, false)
                    }
                )
            }
        } else {
            VStack {
                Spacer()
                ContentUnavailableView {
                    Label(languageManager.string("state.noConsumerGroupsYet.title"), systemImage: "person.3")
                } description: {
                    Text(consumersDescription)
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
                TextField(languageManager.string("consumers.search"), text: $groupSearchText)
                    .textFieldStyle(.roundedBorder)

                Button(action: onRefreshConsumerGroups) {
                    if isRefreshingConsumerGroups {
                        HStack(spacing: 6) {
                            ProgressView().controlSize(.small)
                            Text(languageManager.string("action.refreshing"))
                        }
                    } else {
                        Label(languageManager.string("action.refresh"), systemImage: "arrow.clockwise")
                    }
                }
                .disabled(connectionStatus != .connected || isRefreshingConsumerGroups)

                Button { isCreatingConsumerGroup = true } label: {
                    Label(languageManager.string("action.createConsumerGroup"), systemImage: "plus")
                }
                .buttonStyle(.borderedProminent)
                .disabled(connectionStatus != .connected || isRefreshingConsumerGroups)
            }

            HStack(spacing: 10) {
                Text(languageManager.string("consumers.showing", filteredConsumerGroups.count, consumerGroups.count))
                    .font(.caption)
                    .foregroundStyle(.secondary)
                if needsReconnect {
                    Text(languageManager.string("consumers.staleHint"))
                        .font(.caption)
                        .foregroundStyle(.orange)
                }
                if let consumerGroupListError {
                    Text(consumerGroupListError)
                        .font(.caption)
                        .foregroundStyle(.red)
                    Button(languageManager.string("action.retry"), action: onRefreshConsumerGroups)
                        .font(.caption)
                        .buttonStyle(.borderless)
                }
            }
        }
        .padding(.horizontal, 20)
        .padding(.top, 16)
    }

    private var consumerGroupSidebar: some View {
        List {
            if isRefreshingConsumerGroups && consumerGroups.isEmpty {
                HStack(spacing: 8) {
                    ProgressView().controlSize(.small)
                    Text(languageManager.string("consumers.refreshingSidebar"))
                        .foregroundStyle(.secondary)
                }
                .padding(.vertical, 8)
            }

            ForEach(filteredConsumerGroups, id: \.groupID) { group in
                Button {
                    toggleGroupSelection(group.groupID)
                } label: {
                    VStack(alignment: .leading, spacing: 4) {
                        HStack(alignment: .center, spacing: 8) {
                            Text(group.groupID)
                                .font(.headline)
                                .foregroundStyle(.primary)
                                .lineLimit(1)
                            statusBadge(for: group)
                        }
                        Text(languageManager.string("consumer.groupTypeSummary", group.type))
                            .font(.subheadline)
                            .foregroundStyle(.secondary)
                    }
                    .padding(.vertical, 4)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .contentShape(Rectangle())
                }
                .buttonStyle(.plain)
                .listRowBackground(selectedGroupID == group.groupID ? Color.accentColor.opacity(0.14) : Color.clear)
            }

            if filteredConsumerGroups.isEmpty && !(isRefreshingConsumerGroups && consumerGroups.isEmpty) {
                ContentUnavailableView(
                    languageManager.string("state.noConsumerGroups.title"),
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
    private func consumerGroupDetailPane(_ summary: KafkaConsumerGroupSummary) -> some View {
        let state = groupDetailStateForID(summary.groupID)
        ConsumerGroupDetailView(
            groupID: summary.groupID,
            group: state.value,
            isDetailLoading: state.isLoading,
            detailError: state.errorMessage,
            onLoadDetail: { forceRefresh in
                onLoadConsumerGroupDetail(clusterID, summary.groupID, forceRefresh)
            }
        )
        .id(summary.groupID)
    }

    private var showsConsumerGroupBrowser: Bool {
        switch connectionStatus {
        case .connected: return true
        case .failed, .disconnected, .connecting: return !consumerGroups.isEmpty
        }
    }

    private var filteredConsumerGroups: [KafkaConsumerGroupSummary] {
        let sorted = consumerGroups.sorted { $0.groupID.localizedStandardCompare($1.groupID) == .orderedAscending }
        let keyword = groupSearchText.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !keyword.isEmpty else { return sorted }
        return sorted.filter { $0.groupID.localizedCaseInsensitiveContains(keyword) }
    }

    private var selectedGroupSummary: KafkaConsumerGroupSummary? {
        guard let selectedGroupID else { return nil }
        return filteredConsumerGroups.first { $0.groupID == selectedGroupID }
    }

    private var emptyStateDescription: String {
        groupSearchText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            ? languageManager.string("state.noConsumerGroups.description")
            : languageManager.string("state.noConsumerGroups.filtered")
    }

    private var consumersDescription: String {
        switch connectionStatus {
        case .disconnected: return languageManager.string("state.consumers.disconnected")
        case .connecting: return languageManager.string("state.consumers.connecting")
        case .connected: return languageManager.string("state.consumers.connected")
        case .failed: return languageManager.string("state.consumers.failed")
        }
    }

    private func toggleGroupSelection(_ groupID: String) {
        withAnimation(detailAnimation) { selectedGroupID = selectedGroupID == groupID ? nil : groupID }
        if selectedGroupID == groupID { onLoadConsumerGroupDetail(clusterID, groupID, false) }
    }

    private func clearSelectionIfNeeded() {
        if let selectedGroupID,
           !filteredConsumerGroups.contains(where: { $0.groupID == selectedGroupID }) {
            self.selectedGroupID = nil
        }
    }

    private func statusBadge(for group: KafkaConsumerGroupSummary) -> some View {
        let status = ConsumerGroupDisplayStatus(kafkaState: group.state)
        return Text(languageManager.string(status.localizedKey))
            .font(.caption.weight(.semibold))
            .foregroundStyle(status.color)
            .padding(.horizontal, 8)
            .padding(.vertical, 3)
            .background(status.color.opacity(0.12), in: Capsule())
    }
}
