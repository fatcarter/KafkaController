import SwiftUI
import SwiftData

struct ClusterConsumersSection: View {
    @EnvironmentObject private var languageManager: LanguageManager
    let consumerGroups: [KafkaConsumerGroup]
    let clusterID: PersistentIdentifier
    let connectionStatus: KafkaConfigurationViewModel.ClusterConnectionStatus
    @Binding var groupSearchText: String
    @Binding var selectedGroupID: String?
    let isRefreshingConsumerGroups: Bool
    let needsReconnect: Bool
    let onConnect: () -> Void
    let onRefreshConsumerGroups: () -> Void
    let onRefreshConsumerGroup: (PersistentIdentifier, String) async throws -> KafkaConsumerGroup

    private let detailAnimation = Animation.easeInOut(duration: 0.24)

    var body: some View {
        if showsConsumerGroupBrowser {
            VStack(alignment: .leading, spacing: 16) {
                VStack(alignment: .leading, spacing: 8) {
                    HStack(spacing: 12) {
                        TextField(languageManager.string("consumers.search"), text: $groupSearchText)
                            .textFieldStyle(.roundedBorder)

                        Button(action: onRefreshConsumerGroups) {
                            if isRefreshingConsumerGroups {
                                HStack(spacing: 6) {
                                    ProgressView()
                                        .controlSize(.small)
                                    Text(languageManager.string("action.refreshing"))
                                }
                            } else {
                                Label(languageManager.string("action.refresh"), systemImage: "arrow.clockwise")
                            }
                        }
                        .disabled(connectionStatus != .connected || isRefreshingConsumerGroups)
                    }

                    HStack {
                        Text(languageManager.string("consumers.showing", filteredConsumerGroups.count, consumerGroups.count))
                            .font(.caption)
                            .foregroundStyle(.secondary)

                        if needsReconnect {
                            Text(languageManager.string("consumers.staleHint"))
                                .font(.caption)
                                .foregroundStyle(.orange)
                        }
                    }
                }
                .padding(.horizontal, 20)
                .padding(.top, 16)

                GeometryReader { geometry in
                    HStack(spacing: 0) {
                        consumerGroupSidebar
                            .frame(
                                width: selectedGroup == nil
                                    ? geometry.size.width
                                    : min(max(geometry.size.width * 0.36, 300), 380)
                            )

                        if let selectedGroup {
                            ConsumerGroupDetailView(group: selectedGroup) {
                                try await onRefreshConsumerGroup(clusterID, selectedGroup.groupID)
                            }
                            .id(selectedGroup.groupID)
                                .frame(maxWidth: .infinity, maxHeight: .infinity)
                                .transition(.move(edge: .trailing).combined(with: .opacity))
                        }
                    }
                    .animation(detailAnimation, value: selectedGroupID)
                }
                .frame(maxWidth: .infinity, maxHeight: .infinity)
            }
            .onAppear {
                clearSelectionIfNeeded()
            }
            .onChange(of: groupSearchText) { _, _ in
                clearSelectionIfNeeded()
            }
            .onChange(of: consumerGroups.map(\.groupID)) { _, _ in
                clearSelectionIfNeeded()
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

    private var showsConsumerGroupBrowser: Bool {
        switch connectionStatus {
        case .connected:
            return true
        case .failed:
            return !consumerGroups.isEmpty
        case .disconnected, .connecting:
            return !consumerGroups.isEmpty
        }
    }

    private var consumerGroupSidebar: some View {
        List {
            if isRefreshingConsumerGroups && consumerGroups.isEmpty {
                HStack(spacing: 8) {
                    ProgressView()
                        .controlSize(.small)
                    Text(languageManager.string("consumers.refreshingSidebar"))
                        .foregroundStyle(.secondary)
                }
                .padding(.vertical, 8)
            } else {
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

                                statusBadge(for: group.displayStatus)
                            }

                            Text("\(group.topics.count) topics · \(group.members.count) members")
                                .font(.subheadline)
                                .foregroundStyle(.secondary)
                        }
                        .padding(.vertical, 4)
                        .frame(maxWidth: .infinity, alignment: .leading)
                        .contentShape(Rectangle())
                    }
                    .buttonStyle(.plain)
                    .listRowBackground(
                        selectedGroupID == group.groupID
                            ? Color.accentColor.opacity(0.14)
                            : Color.clear
                    )
                }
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

    private var filteredConsumerGroups: [KafkaConsumerGroup] {
        let sortedGroups = consumerGroups.sorted { $0.groupID.localizedStandardCompare($1.groupID) == .orderedAscending }
        let keyword = groupSearchText.trimmingCharacters(in: .whitespacesAndNewlines)

        guard !keyword.isEmpty else {
            return sortedGroups
        }

        return sortedGroups.filter { group in
            group.groupID.localizedCaseInsensitiveContains(keyword)
        }
    }

    private var selectedGroup: KafkaConsumerGroup? {
        guard let selectedGroupID else { return nil }
        return filteredConsumerGroups.first { $0.groupID == selectedGroupID }
    }

    private var emptyStateDescription: String {
        if groupSearchText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            return languageManager.string("state.noConsumerGroups.description")
        }

        return languageManager.string("state.noConsumerGroups.filtered")
    }

    private var consumersDescription: String {
        switch connectionStatus {
        case .disconnected:
            return languageManager.string("state.consumers.disconnected")
        case .connecting:
            return languageManager.string("state.consumers.connecting")
        case .connected:
            return languageManager.string("state.consumers.connected")
        case .failed:
            return languageManager.string("state.consumers.failed")
        }
    }

    private func toggleGroupSelection(_ groupID: String) {
        withAnimation(detailAnimation) {
            if selectedGroupID == groupID {
                selectedGroupID = nil
            } else {
                selectedGroupID = groupID
            }
        }
    }

    private func clearSelectionIfNeeded() {
        if let selectedGroupID,
           !filteredConsumerGroups.contains(where: { $0.groupID == selectedGroupID }) {
            self.selectedGroupID = nil
        }
    }

    @ViewBuilder
    private func statusBadge(for status: ConsumerGroupDisplayStatus) -> some View {
        Text(languageManager.string(status.localizedKey))
            .font(.caption.weight(.semibold))
            .foregroundStyle(status.color)
            .padding(.horizontal, 8)
            .padding(.vertical, 3)
            .background(status.color.opacity(0.12), in: Capsule())
    }
}
