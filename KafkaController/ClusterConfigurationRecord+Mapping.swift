import Foundation

extension ClusterConfigurationRecord {
    var securityProtocol: KafkaSecurityProtocol {
        KafkaSecurityProtocol(rawValue: securityProtocolRawValue) ?? .plaintext
    }

    var saslMechanism: KafkaSASLMechanism {
        KafkaSASLMechanism(rawValue: saslMechanismRawValue) ?? .plain
    }

    var connectionConfiguration: KafkaConnectionConfiguration {
        KafkaConnectionConfiguration(
            name: name,
            bootstrapServers: bootstrapServers,
            clientID: clientID,
            securityProtocol: securityProtocol,
            saslMechanism: saslMechanism,
            saslUsername: saslUsername,
            saslPassword: saslPassword,
            sslCAPath: sslCAPath,
            sslCertificatePath: sslCertificatePath,
            sslKeyPath: sslKeyPath,
            sslKeyPassword: sslKeyPassword,
            requestTimeoutMilliseconds: requestTimeoutMilliseconds,
            enableSSLVerification: enableSSLVerification
        )
    }

    static func defaultRecord() -> ClusterConfigurationRecord {
        let configuration = KafkaConnectionConfiguration()
        return ClusterConfigurationRecord(configuration: configuration)
    }

    convenience init(configuration: KafkaConnectionConfiguration) {
        self.init(
            name: configuration.name,
            bootstrapServers: configuration.bootstrapServers,
            clientID: configuration.clientID,
            securityProtocolRawValue: configuration.securityProtocol.rawValue,
            saslMechanismRawValue: configuration.saslMechanism.rawValue,
            saslUsername: configuration.saslUsername,
            saslPassword: configuration.saslPassword,
            sslCAPath: configuration.sslCAPath,
            sslCertificatePath: configuration.sslCertificatePath,
            sslKeyPath: configuration.sslKeyPath,
            sslKeyPassword: configuration.sslKeyPassword,
            requestTimeoutMilliseconds: configuration.requestTimeoutMilliseconds,
            enableSSLVerification: configuration.enableSSLVerification
        )
    }

    func apply(configuration: KafkaConnectionConfiguration) {
        name = configuration.name
        bootstrapServers = configuration.bootstrapServers
        clientID = configuration.clientID
        securityProtocolRawValue = configuration.securityProtocol.rawValue
        saslMechanismRawValue = configuration.saslMechanism.rawValue
        saslUsername = configuration.saslUsername
        saslPassword = configuration.saslPassword
        sslCAPath = configuration.sslCAPath
        sslCertificatePath = configuration.sslCertificatePath
        sslKeyPath = configuration.sslKeyPath
        sslKeyPassword = configuration.sslKeyPassword
        requestTimeoutMilliseconds = configuration.requestTimeoutMilliseconds
        enableSSLVerification = configuration.enableSSLVerification
        updatedAt = .now
    }
}
