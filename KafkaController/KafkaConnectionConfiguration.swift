import Foundation

enum KafkaClientIdentifier {
    static let prefix = "KafkaController-"
    private static let suffixLength = 8
    private static let alphabet = Array("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz")

    static func generate() -> String {
        var generator = SystemRandomNumberGenerator()
        return generate(using: &generator)
    }

    static func generate<Generator: RandomNumberGenerator>(using generator: inout Generator) -> String {
        let suffix = String((0 ..< suffixLength).map { _ in
            alphabet.randomElement(using: &generator)!
        })
        return prefix + suffix
    }

    static func isGeneratedIdentifier(_ value: String) -> Bool {
        guard value.hasPrefix(prefix) else { return false }
        let suffix = value.dropFirst(prefix.count)
        return suffix.count == suffixLength && suffix.allSatisfy { character in
            character.isASCII && (character.isLetter || character.isNumber)
        }
    }
}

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

    static func newCluster(name: String) -> KafkaConnectionConfiguration {
        var configuration = KafkaConnectionConfiguration(name: name)
        configuration.clientID = KafkaClientIdentifier.generate()
        return configuration
    }

    var kafkaConfig: KafkaConfig {
        KafkaConfig(bootstrapServers: bootstrapServers, clientID: clientID)
    }
}
