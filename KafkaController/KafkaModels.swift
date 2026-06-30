import Foundation

struct KafkaConfig: Sendable {
    let bootstrapServers: String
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
