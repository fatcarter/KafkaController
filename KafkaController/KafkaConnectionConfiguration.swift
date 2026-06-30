import Foundation

enum KafkaSecurityProtocol: String, CaseIterable, Identifiable, Sendable {
    case plaintext = "PLAINTEXT"
    case ssl = "SSL"
    case saslPlaintext = "SASL_PLAINTEXT"
    case saslSSL = "SASL_SSL"

    var id: String { rawValue }
}

enum KafkaSASLMechanism: String, CaseIterable, Identifiable, Sendable {
    case plain = "PLAIN"
    case scramSHA256 = "SCRAM-SHA-256"
    case scramSHA512 = "SCRAM-SHA-512"
    case gssapi = "GSSAPI"
    case oauthBearer = "OAUTHBEARER"

    var id: String { rawValue }
}

struct KafkaConnectionConfiguration: Sendable, Equatable {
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

    var kafkaConfig: KafkaConfig {
        KafkaConfig(bootstrapServers: bootstrapServers)
    }
}
