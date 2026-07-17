import SwiftUI

struct ClusterOverviewSection: View {
    @EnvironmentObject private var languageManager: LanguageManager
    let cluster: ClusterConfigurationRecord
    let connectionStatus: KafkaConfigurationViewModel.ClusterConnectionStatus
    let metadataSummary: KafkaMetadataSummary?
    let brokerConfigurations: [KafkaBrokerConfiguration]
    let brokerConfigurationErrors: [Int32: String]
    let isRefreshingBrokerConfigurations: Bool
    let needsReconnect: Bool
    let canCancelConnection: Bool
    let onConnect: () -> Void
    let onDisconnect: () -> Void
    let onCancelConnection: () -> Void
    let onRegenerateClientID: () -> Void
    let onRefreshClusterOverview: () -> Void
    let onEditConfiguration: () -> Void
    let onDeleteCluster: () -> Void

    @State private var showDeleteConfirmation = false
    @State private var brokerConfigurationSearchText = ""
    @State private var expandedBrokerIDs: Set<Int32> = []

    var body: some View {
        Form {
            Section(languageManager.string("overview.connection")) {
                LabeledContent(languageManager.string("overview.status")) {
                    Text(statusText)
                        .foregroundStyle(statusColor)
                }
                LabeledContent(languageManager.string("overview.bootstrapServers"), value: cluster.bootstrapServers)
                LabeledContent(languageManager.string("overview.clientID")) {
                    HStack(spacing: 8) {
                        Text(cluster.clientID)
                            .textSelection(.enabled)
                        Button(action: onRegenerateClientID) {
                            Image(systemName: "arrow.clockwise")
                        }
                        .buttonStyle(.borderless)
                        .disabled(!connectionStatus.allowsClientIDRegeneration)
                        .help(languageManager.string("action.regenerateClientID"))
                        .accessibilityLabel(languageManager.string("action.regenerateClientID"))
                    }
                }

                if needsReconnect {
                    Text(languageManager.string("overview.reconnectHint"))
                        .foregroundStyle(.orange)
                }

                HStack {
                    if connectionStatus == .connecting && canCancelConnection {
                        Button(languageManager.string("action.cancelConnection"), action: onCancelConnection)
                    } else if connectionStatus != .connected {
                        Button(languageManager.string("action.connect"), action: onConnect)
                            .buttonStyle(.borderedProminent)
                            .disabled(connectionStatus == .connecting)
                    }

                    if connectionStatus == .connected {
                        Button(languageManager.string("action.disconnect"), action: onDisconnect)
                    }

                    Button(languageManager.string("action.editConfiguration"), action: onEditConfiguration)

                    Button(languageManager.string("action.deleteCluster"), role: .destructive) {
                        showDeleteConfirmation = true
                    }
                    .buttonStyle(.borderedProminent)
                    .tint(.red)
                }
            }

            Section(languageManager.string("overview.summary")) {
                LabeledContent(languageManager.string("overview.brokerCount"), value: metadataSummary.map { "\($0.brokers.count)" } ?? "-")
                LabeledContent(languageManager.string("overview.topicCount"), value: metadataSummary.map { "\($0.topics.count)" } ?? "-")
                LabeledContent(languageManager.string("overview.securityProtocol"), value: cluster.securityProtocol.rawValue)
                LabeledContent(languageManager.string("overview.requestTimeout"), value: languageManager.string("overview.requestTimeoutValue", cluster.requestTimeoutMilliseconds))
            }

            if let metadataSummary {
                Section(languageManager.string("overview.brokers")) {
                    ForEach(Array(metadataSummary.brokers.enumerated()), id: \.offset) { _, broker in
                        VStack(alignment: .leading, spacing: 4) {
                            Text("\(broker.host):\(String(broker.port))")
                            Text(languageManager.string("overview.brokerID", broker.id))
                                .font(.caption)
                                .foregroundStyle(.secondary)
                        }
                        .padding(.vertical, 2)
                    }
                }

                Section {
                    LabeledContent(languageManager.string("overview.totalPartitions"), value: "\(metadataSummary.totalPartitionCount)")
                    LabeledContent(languageManager.string("overview.topicWithMostPartitions"), value: metadataSummary.topicWithMostPartitionsName)
                    LabeledContent(languageManager.string("overview.largestPartitionCount"), value: "\(metadataSummary.largestPartitionCount)")

                    if isRefreshingBrokerConfigurations {
                        HStack(spacing: 8) {
                            ProgressView().controlSize(.small)
                            Text(languageManager.string("overview.loadingBrokerConfigurations"))
                                .foregroundStyle(.secondary)
                        }
                    }

                    if !brokerConfigurations.isEmpty {
                        TextField(
                            languageManager.string("overview.searchBrokerConfigurations"),
                            text: $brokerConfigurationSearchText
                        )
                        .textFieldStyle(.roundedBorder)

                        ForEach(brokerConfigurations) { configuration in
                            DisclosureGroup(
                                isExpanded: brokerExpansionBinding(for: configuration.brokerID)
                            ) {
                                let entries = visibleEntries(in: configuration)
                                if entries.isEmpty {
                                    Text(languageManager.string("overview.noMatchingBrokerConfigurations"))
                                        .foregroundStyle(.secondary)
                                } else {
                                    ForEach(entries) { entry in
                                        brokerConfigurationRow(entry)
                                    }
                                }
                            } label: {
                                LabeledContent(
                                    languageManager.string("overview.brokerConfiguration", configuration.brokerID),
                                    value: languageManager.string("overview.configurationCount", configuration.entries.count)
                                )
                            }
                        }
                    }

                    ForEach(brokerConfigurationErrors.keys.sorted(), id: \.self) { brokerID in
                        if let message = brokerConfigurationErrors[brokerID] {
                            VStack(alignment: .leading, spacing: 4) {
                                Text(languageManager.string("overview.brokerConfigurationUnavailable", brokerID))
                                    .font(.subheadline.weight(.semibold))
                                Text(message)
                                    .font(.caption)
                                    .foregroundStyle(.red)
                            }
                        }
                    }
                } header: {
                    HStack {
                        Text(languageManager.string("overview.clusterMetadata"))
                        Spacer()
                        Button(action: onRefreshClusterOverview) {
                            Image(systemName: "arrow.clockwise")
                        }
                        .buttonStyle(.borderless)
                        .disabled(connectionStatus != .connected || isRefreshingBrokerConfigurations)
                        .help(languageManager.string("action.refreshClusterMetadata"))
                        .accessibilityLabel(languageManager.string("action.refreshClusterMetadata"))
                    }
                }
            }

            if case let .failed(message) = connectionStatus {
                Section(languageManager.string("overview.lastError")) {
                    Text(message)
                        .foregroundStyle(.red)
                }
            }
        }
        .formStyle(.grouped)
        .confirmationDialog(
            languageManager.string("dialog.deleteCluster.title"),
            isPresented: $showDeleteConfirmation,
            titleVisibility: .visible
        ) {
            Button(languageManager.string("dialog.deleteCluster.confirm"), role: .destructive, action: onDeleteCluster)
            Button(languageManager.string("action.cancel"), role: .cancel) {}
        } message: {
            Text(languageManager.string("dialog.deleteCluster.message"))
        }
        .onChange(of: brokerConfigurations.map(\.brokerID)) { _, brokerIDs in
            guard expandedBrokerIDs.isEmpty, let firstBrokerID = brokerIDs.sorted().first else { return }
            expandedBrokerIDs.insert(firstBrokerID)
        }
    }

    private var statusText: String {
        switch connectionStatus {
        case .disconnected:
            return languageManager.string("status.disconnected")
        case .connecting:
            return languageManager.string("status.connecting")
        case .connected:
            return needsReconnect ? languageManager.string("status.connectedReconnectRequired") : languageManager.string("status.connected")
        case .failed:
            return languageManager.string("status.connectionFailed")
        }
    }

    private var statusColor: Color {
        switch connectionStatus {
        case .disconnected:
            return .secondary
        case .connecting:
            return .orange
        case .connected:
            return needsReconnect ? .orange : .green
        case .failed:
            return .red
        }
    }

    private func brokerExpansionBinding(for brokerID: Int32) -> Binding<Bool> {
        Binding(
            get: { expandedBrokerIDs.contains(brokerID) },
            set: { isExpanded in
                if isExpanded {
                    expandedBrokerIDs.insert(brokerID)
                } else {
                    expandedBrokerIDs.remove(brokerID)
                }
            }
        )
    }

    private func visibleEntries(in configuration: KafkaBrokerConfiguration) -> [KafkaBrokerConfigEntry] {
        let keyword = brokerConfigurationSearchText.trimmingCharacters(in: .whitespacesAndNewlines)
        let entries = keyword.isEmpty
            ? configuration.entries
            : configuration.entries.filter { entry in
                entry.name.localizedCaseInsensitiveContains(keyword) ||
                    (entry.value?.localizedCaseInsensitiveContains(keyword) ?? false)
            }
        return KafkaBrokerConfigurationOrdering.sorted(entries)
    }

    private func brokerConfigurationRow(_ entry: KafkaBrokerConfigEntry) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            Text(entry.name)
                .font(.body.monospaced())
            Text(brokerConfigurationValue(entry))
                .foregroundStyle(.secondary)
                .textSelection(.enabled)
            Text(brokerConfigurationDetails(entry))
                .font(.caption)
                .foregroundStyle(.tertiary)
        }
        .padding(.vertical, 2)
    }

    private func brokerConfigurationValue(_ entry: KafkaBrokerConfigEntry) -> String {
        if entry.isSensitive {
            return languageManager.string("overview.configurationSensitive")
        }
        return entry.value ?? languageManager.string("overview.configurationUnavailable")
    }

    private func brokerConfigurationDetails(_ entry: KafkaBrokerConfigEntry) -> String {
        var details = [languageManager.string(configurationSourceKey(entry.source))]
        if entry.isDefault {
            details.append(languageManager.string("overview.configurationDefault"))
        }
        if entry.isReadOnly {
            details.append(languageManager.string("overview.configurationReadOnly"))
        }
        return details.joined(separator: " · ")
    }

    private func configurationSourceKey(_ source: Int32) -> String {
        switch source {
        case 1: return "overview.configurationSource.dynamicTopic"
        case 2: return "overview.configurationSource.dynamicBroker"
        case 3: return "overview.configurationSource.dynamicDefaultBroker"
        case 4: return "overview.configurationSource.staticBroker"
        case 5: return "overview.configurationSource.default"
        case 6: return "overview.configurationSource.dynamicBrokerLogger"
        case 7: return "overview.configurationSource.clientMetrics"
        case 8: return "overview.configurationSource.group"
        default: return "overview.configurationSource.unknown"
        }
    }
}
