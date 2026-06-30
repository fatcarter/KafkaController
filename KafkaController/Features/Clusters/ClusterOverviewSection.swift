import SwiftUI

struct ClusterOverviewSection: View {
    @EnvironmentObject private var languageManager: LanguageManager
    let cluster: ClusterConfigurationRecord
    let connectionStatus: KafkaConfigurationViewModel.ClusterConnectionStatus
    let metadata: KafkaMetadata?
    let needsReconnect: Bool
    let onConnect: () -> Void
    let onDisconnect: () -> Void
    let onEditConfiguration: () -> Void
    let onDeleteCluster: () -> Void

    @State private var showDeleteConfirmation = false

    var body: some View {
        Form {
            Section(languageManager.string("overview.connection")) {
                LabeledContent(languageManager.string("overview.status")) {
                    Text(statusText)
                        .foregroundStyle(statusColor)
                }
                LabeledContent(languageManager.string("overview.bootstrapServers"), value: cluster.bootstrapServers)
                LabeledContent(languageManager.string("overview.clientID"), value: cluster.clientID)

                if needsReconnect {
                    Text(languageManager.string("overview.reconnectHint"))
                        .foregroundStyle(.orange)
                }

                HStack {
                    if connectionStatus != .connected {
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
                LabeledContent(languageManager.string("overview.brokerCount"), value: metadata.map { "\($0.brokers.count)" } ?? "-")
                LabeledContent(languageManager.string("overview.topicCount"), value: metadata.map { "\($0.topics.count)" } ?? "-")
                LabeledContent(languageManager.string("overview.securityProtocol"), value: cluster.securityProtocol.rawValue)
                LabeledContent(languageManager.string("overview.requestTimeout"), value: languageManager.string("overview.requestTimeoutValue", cluster.requestTimeoutMilliseconds))
            }

            if let metadata {
                Section(languageManager.string("overview.brokers")) {
                    ForEach(Array(metadata.brokers.enumerated()), id: \.offset) { _, broker in
                        VStack(alignment: .leading, spacing: 4) {
                            Text("\(broker.host):\(String(broker.port))")
                            Text(languageManager.string("overview.brokerID", broker.id))
                                .font(.caption)
                                .foregroundStyle(.secondary)
                        }
                        .padding(.vertical, 2)
                    }
                }

                Section(languageManager.string("overview.clusterMetadata")) {
                    LabeledContent(languageManager.string("overview.totalPartitions"), value: "\(metadata.totalPartitionCount)")
                    LabeledContent(languageManager.string("overview.topicWithMostPartitions"), value: metadata.topicWithMostPartitionsName)
                    LabeledContent(languageManager.string("overview.largestPartitionCount"), value: "\(metadata.largestPartitionCount)")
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
}
