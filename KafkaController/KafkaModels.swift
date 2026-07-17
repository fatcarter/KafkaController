import Foundation

struct KafkaConfig: Sendable {
    let bootstrapServers: String
    let clientID: String
}

enum KafkaMessageFetchPosition: String, CaseIterable, Identifiable, Sendable {
    case latest
    case earliest

    var id: String { rawValue }

    var localizedKey: String {
        switch self {
        case .latest:
            return "position.latest"
        case .earliest:
            return "position.earliest"
        }
    }
}

struct KafkaBrokerInfo: Sendable {
    let id: Int32
    let host: String
    let port: Int32
}

struct KafkaTopicInfo: Sendable, Identifiable {
    let name: String
    let partitionCount: Int32
    let partitions: [KafkaPartitionInfo]

    var id: String { name }
}

struct KafkaTopicSummary: Sendable, Identifiable, Equatable {
    let name: String
    let partitionCount: Int32

    var id: String { name }
}

struct KafkaPartitionInfo: Sendable, Identifiable {
    let id: Int32
    let leaderBrokerID: Int32
    let replicaBrokerIDs: [Int32]
    let inSyncReplicaBrokerIDs: [Int32]
    let lowWatermark: Int64?
    let highWatermark: Int64?
}

struct KafkaMetadata: Sendable {
    let brokers: [KafkaBrokerInfo]
    let topics: [KafkaTopicInfo]
}

struct KafkaMetadataSummary: Sendable {
    let brokers: [KafkaBrokerInfo]
    let topics: [KafkaTopicSummary]
}

struct KafkaBrokerConfigEntry: Sendable, Identifiable, Equatable {
    let name: String
    let value: String?
    let source: Int32
    let isReadOnly: Bool
    let isDefault: Bool
    let isSensitive: Bool

    var id: String { name }
}

struct KafkaBrokerConfiguration: Sendable, Identifiable, Equatable {
    let brokerID: Int32
    let entries: [KafkaBrokerConfigEntry]

    var id: Int32 { brokerID }
}

enum KafkaBrokerConfigurationOrdering {
    private static let commonNames = [
        "node.id",
        "broker.id",
        "listeners",
        "advertised.listeners",
        "listener.security.protocol.map",
        "inter.broker.listener.name",
        "num.partitions",
        "default.replication.factor",
        "min.insync.replicas",
        "auto.create.topics.enable",
        "delete.topic.enable",
        "log.dirs",
        "log.retention.ms",
        "log.retention.hours",
        "log.segment.bytes",
        "message.max.bytes",
        "replica.fetch.max.bytes",
        "offsets.topic.replication.factor",
        "transaction.state.log.replication.factor",
        "unclean.leader.election.enable",
        "inter.broker.protocol.version",
        "log.message.format.version"
    ]

    static func sorted(_ entries: [KafkaBrokerConfigEntry]) -> [KafkaBrokerConfigEntry] {
        let rankByName = Dictionary(
            uniqueKeysWithValues: commonNames.enumerated().map { ($1, $0) }
        )
        return entries.sorted { lhs, rhs in
            let lhsRank = rankByName[lhs.name] ?? Int.max
            let rhsRank = rankByName[rhs.name] ?? Int.max
            if lhsRank != rhsRank { return lhsRank < rhsRank }
            return lhs.name.localizedStandardCompare(rhs.name) == .orderedAscending
        }
    }
}

struct KafkaTopicPartitionAssignment: Sendable {
    let topic: String
    let partition: Int32
}

struct KafkaConsumerMember: Sendable {
    let consumerID: String
    let clientID: String
    let groupInstanceID: String?
    let host: String
    let assignments: [KafkaTopicPartitionAssignment]
}

struct KafkaConsumerGroup: Sendable {
    let groupID: String
    let state: String
    let type: String
    let partitionAssignor: String?
    let topics: [KafkaTopicInfo]
    let members: [KafkaConsumerMember]
    let partitionStatuses: [KafkaConsumerPartitionStatus]
}

struct KafkaConsumerGroupSummary: Sendable, Identifiable, Equatable {
    let groupID: String
    let state: String
    let type: String

    var id: String { groupID }

    /// Describe 的有效字段覆盖 List 结果；缺失字段保留旧值，避免兼容回退反而丢失信息。
    func mergingDescription(_ description: KafkaConsumerGroupSummary) -> KafkaConsumerGroupSummary {
        KafkaConsumerGroupSummary(
            groupID: groupID,
            state: Self.isAvailable(description.state) ? description.state : state,
            type: Self.isAvailable(description.type) ? description.type : type
        )
    }

    private static func isAvailable(_ value: String) -> Bool {
        let normalized = value.trimmingCharacters(in: .whitespacesAndNewlines)
        return !normalized.isEmpty && normalized.caseInsensitiveCompare("unknown") != .orderedSame
    }
}

enum KafkaConsumerGroupInitialPosition: String, CaseIterable, Identifiable, Sendable {
    case latest
    case earliest

    var id: String { rawValue }

    var localizedKey: String {
        switch self {
        case .latest:
            return "position.latest"
        case .earliest:
            return "position.earliest"
        }
    }
}

enum KafkaConsumerGroupCreationStrategy: String, Sendable {
    case alterOffsets
    case offsetCommit
}

struct KafkaConsumerGroupCreationRequest: Sendable, Equatable {
    let groupID: String
    let topics: [String]
    let initialPosition: KafkaConsumerGroupInitialPosition

    init(
        groupID: String,
        topics: [String],
        initialPosition: KafkaConsumerGroupInitialPosition = .latest
    ) throws {
        let normalizedGroupID = groupID.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !normalizedGroupID.isEmpty else {
            throw KafkaConsumerGroupCreationValidationError.groupIDRequired
        }
        guard !normalizedGroupID.contains("\0") else {
            throw KafkaConsumerGroupCreationValidationError.groupIDContainsNull
        }

        let normalizedTopics = Array(
            Set(topics.map { $0.trimmingCharacters(in: .whitespacesAndNewlines) })
        ).sorted { $0.localizedStandardCompare($1) == .orderedAscending }
        guard !normalizedTopics.isEmpty,
              !normalizedTopics.contains(where: \.isEmpty) else {
            throw KafkaConsumerGroupCreationValidationError.topicRequired
        }
        guard !normalizedTopics.contains(where: { $0.hasPrefix("__") }) else {
            throw KafkaConsumerGroupCreationValidationError.internalTopicNotAllowed
        }

        self.groupID = normalizedGroupID
        self.topics = normalizedTopics
        self.initialPosition = initialPosition
    }
}

enum KafkaConsumerGroupCreationValidationError: LocalizedError, Equatable {
    case groupIDRequired
    case groupIDContainsNull
    case topicRequired
    case internalTopicNotAllowed

    var errorDescription: String? {
        switch self {
        case .groupIDRequired:
            return LanguageManager.shared.string("createConsumerGroup.validation.groupIDRequired")
        case .groupIDContainsNull:
            return LanguageManager.shared.string("createConsumerGroup.validation.groupIDInvalid")
        case .topicRequired:
            return LanguageManager.shared.string("createConsumerGroup.validation.topicRequired")
        case .internalTopicNotAllowed:
            return LanguageManager.shared.string("createConsumerGroup.validation.internalTopic")
        }
    }
}

enum KafkaConsumerGroupCreationResult: Sendable {
    case created(groupID: String, strategy: KafkaConsumerGroupCreationStrategy)
    case createdNeedsRefresh(groupID: String, strategy: KafkaConsumerGroupCreationStrategy, message: String)
}

struct KafkaConsumerPartitionStatus: Sendable, Identifiable {
    let topic: String
    let partition: Int32
    let consumerID: String?
    let clientID: String?
    let host: String?
    let committedOffset: Int64?
    let highWatermark: Int64?
    let lag: Int64?

    var id: String { "\(topic)-\(partition)" }
}

struct KafkaMessageRecord: Sendable, Identifiable {
    let offset: Int64
    let timestamp: Date?
    let partition: Int32
    let key: String?
    let value: String?

    var id: String { "\(partition)-\(offset)" }
}

enum KafkaClientError: LocalizedError {
    case invalidStringEncoding
    case initializationFailed(String)
    case operationFailed(String)

    var errorDescription: String? {
        switch self {
        case .invalidStringEncoding:
            return LanguageManager.shared.string("error.invalidUTF8")
        case let .initializationFailed(message):
            return LanguageManager.shared.string("error.clientInit", message)
        case let .operationFailed(message):
            return LanguageManager.shared.string("error.operationFailed", message)
        }
    }
}
