import Foundation
import SwiftUI

enum ClusterDetailSection: String, CaseIterable, Identifiable {
    case overview
    case metadata
    case consumers

    var id: String { rawValue }

    var localizedKey: String {
        switch self {
        case .overview:
            return "section.overview"
        case .metadata:
            return "section.topics"
        case .consumers:
            return "section.consumers"
        }
    }
}

struct ClusterConfigurationDraft: Equatable {
    var name: String = "Default Cluster"
    var bootstrapServers: String = "172.16.9.71:9092"
    var clientID: String = "KafkaController"
    var securityProtocol: KafkaSecurityProtocol = .plaintext
    var saslMechanism: KafkaSASLMechanism = .plain
    var saslUsername: String = ""
    var saslPassword: String = ""
    var sslCAPath: String = ""
    var sslCertificatePath: String = ""
    var sslKeyPath: String = ""
    var sslKeyPassword: String = ""
    var requestTimeoutMilliseconds: Int = 5_000
    var enableSSLVerification: Bool = true

    init() {}

    init(configuration: KafkaConnectionConfiguration) {
        name = configuration.name
        bootstrapServers = configuration.bootstrapServers
        clientID = configuration.clientID
        securityProtocol = configuration.securityProtocol
        saslMechanism = configuration.saslMechanism
        saslUsername = configuration.saslUsername
        saslPassword = configuration.saslPassword
        sslCAPath = configuration.sslCAPath
        sslCertificatePath = configuration.sslCertificatePath
        sslKeyPath = configuration.sslKeyPath
        sslKeyPassword = configuration.sslKeyPassword
        requestTimeoutMilliseconds = configuration.requestTimeoutMilliseconds
        enableSSLVerification = configuration.enableSSLVerification
    }

    func asConfiguration() -> KafkaConnectionConfiguration {
        KafkaConnectionConfiguration(
            name: name.trimmingCharacters(in: .whitespacesAndNewlines),
            bootstrapServers: bootstrapServers.trimmingCharacters(in: .whitespacesAndNewlines),
            clientID: clientID.trimmingCharacters(in: .whitespacesAndNewlines),
            securityProtocol: securityProtocol,
            saslMechanism: saslMechanism,
            saslUsername: saslUsername,
            saslPassword: saslPassword,
            sslCAPath: sslCAPath.trimmingCharacters(in: .whitespacesAndNewlines),
            sslCertificatePath: sslCertificatePath.trimmingCharacters(in: .whitespacesAndNewlines),
            sslKeyPath: sslKeyPath.trimmingCharacters(in: .whitespacesAndNewlines),
            sslKeyPassword: sslKeyPassword,
            requestTimeoutMilliseconds: requestTimeoutMilliseconds,
            enableSSLVerification: enableSSLVerification
        )
    }
}

struct FormMessage {
    enum Level {
        case info
        case success
        case error
    }

    let level: Level
    let messageKey: String

    static func info(_ messageKey: String) -> FormMessage {
        FormMessage(level: .info, messageKey: messageKey)
    }

    static func success(_ messageKey: String) -> FormMessage {
        FormMessage(level: .success, messageKey: messageKey)
    }

    static func error(_ messageKey: String) -> FormMessage {
        FormMessage(level: .error, messageKey: messageKey)
    }
}

extension FormMessage.Level {
    var color: Color {
        switch self {
        case .info:
            return .secondary
        case .success:
            return .green
        case .error:
            return .red
        }
    }
}

extension KafkaMetadataSummary {
    var totalPartitionCount: Int {
        topics.reduce(0) { $0 + Int($1.partitionCount) }
    }

    var topicWithMostPartitionsName: String {
        topics.max(by: { $0.partitionCount < $1.partitionCount })?.name ?? "-"
    }

    var largestPartitionCount: Int {
        Int(topics.map(\.partitionCount).max() ?? 0)
    }

    func isProtectedTopic(_ topicName: String) -> Bool {
        topicName == topicWithMostPartitionsName || topicName.hasPrefix("__")
    }
}

extension KafkaConsumerGroup {
    var partitionStatusTopics: [String] {
        Array(Set(partitionStatuses.map(\.topic))).sorted { $0.localizedStandardCompare($1) == .orderedAscending }
    }

    var displayStatus: ConsumerGroupDisplayStatus {
        ConsumerGroupDisplayStatus(kafkaState: state)
    }
}

extension KafkaConsumerGroupSummary {
    var displayStatus: ConsumerGroupDisplayStatus {
        ConsumerGroupDisplayStatus(kafkaState: state)
    }
}

enum ConsumerGroupDisplayStatus {
    case active
    case rebalancing
    case inactive
    case unknown

    init(kafkaState: String) {
        switch kafkaState.trimmingCharacters(in: .whitespacesAndNewlines).lowercased() {
        case "stable":
            self = .active
        case "preparingrebalance", "completingrebalance":
            self = .rebalancing
        case "empty", "dead":
            self = .inactive
        default:
            self = .unknown
        }
    }

    var localizedKey: String {
        switch self {
        case .active:
            return "consumer.groupStatus.active"
        case .rebalancing:
            return "consumer.groupStatus.rebalancing"
        case .inactive:
            return "consumer.groupStatus.inactive"
        case .unknown:
            return "consumer.groupStatus.unknown"
        }
    }

    var color: Color {
        switch self {
        case .active:
            return .green
        case .rebalancing:
            return .orange
        case .inactive:
            return .secondary
        case .unknown:
            return .red
        }
    }
}
