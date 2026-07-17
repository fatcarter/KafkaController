import SwiftUI

struct ClusterListRow: View {
    @EnvironmentObject private var languageManager: LanguageManager
    let cluster: ClusterConfigurationRecord
    let status: KafkaConfigurationViewModel.ClusterConnectionStatus
    let needsReconnect: Bool

    var body: some View {
        HStack(alignment: .top, spacing: 10) {
            Image(systemName: statusIconName)
                .foregroundStyle(statusColor)
                .frame(width: 18)

            VStack(alignment: .leading, spacing: 4) {
                HStack {
                    Text(cluster.name)
                        .font(.headline)

                    if needsReconnect {
                        Text(languageManager.string("badge.reconnect"))
                            .font(.caption)
                            .padding(.horizontal, 6)
                            .padding(.vertical, 2)
                            .background(.orange.opacity(0.15), in: Capsule())
                            .foregroundStyle(.orange)
                    }
                }

                Text(cluster.bootstrapServers)
                    .font(.subheadline)
                    .foregroundStyle(.secondary)

                Text(statusText)
                    .font(.caption)
                    .foregroundStyle(statusColor)
            }

            Spacer(minLength: 8)

            Image(systemName: "line.3.horizontal")
                .font(.caption)
                .foregroundStyle(.tertiary)
                .help(languageManager.string("action.reorderCluster"))
                .accessibilityLabel(languageManager.string("action.reorderCluster"))
        }
        .padding(.vertical, 4)
    }

    private var statusText: String {
        switch status {
        case .disconnected:
            return languageManager.string("status.disconnected")
        case .connecting:
            return languageManager.string("status.connecting")
        case .connected:
            return needsReconnect ? languageManager.string("status.connectedReconnectRequired") : languageManager.string("status.connected")
        case let .failed(message):
            return languageManager.string("status.failedMessage", message)
        }
    }

    private var statusIconName: String {
        switch status {
        case .disconnected:
            return "circle"
        case .connecting:
            return "arrow.triangle.2.circlepath.circle"
        case .connected:
            return needsReconnect ? "exclamationmark.circle.fill" : "checkmark.circle.fill"
        case .failed:
            return "xmark.circle.fill"
        }
    }

    private var statusColor: Color {
        switch status {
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
