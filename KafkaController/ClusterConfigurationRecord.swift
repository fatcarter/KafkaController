import Foundation
import SwiftData

@Model
final class ClusterConfigurationRecord {
    var name: String
    var bootstrapServers: String
    var clientID: String
    var securityProtocolRawValue: String
    var saslMechanismRawValue: String
    var saslUsername: String
    var saslPassword: String
    var sslCAPath: String
    var sslCertificatePath: String
    var sslKeyPath: String
    var sslKeyPassword: String
    var requestTimeoutMilliseconds: Int
    var enableSSLVerification: Bool
    /// Cluster 在左侧列表中的人工排序位置，数值越小越靠前。
    var sortOrder: Int = 0
    var createdAt: Date
    var updatedAt: Date

    init(
        name: String,
        bootstrapServers: String,
        clientID: String,
        securityProtocolRawValue: String,
        saslMechanismRawValue: String,
        saslUsername: String,
        saslPassword: String,
        sslCAPath: String,
        sslCertificatePath: String,
        sslKeyPath: String,
        sslKeyPassword: String,
        requestTimeoutMilliseconds: Int,
        enableSSLVerification: Bool,
        sortOrder: Int = 0,
        createdAt: Date = .now,
        updatedAt: Date = .now
    ) {
        self.name = name
        self.bootstrapServers = bootstrapServers
        self.clientID = clientID
        self.securityProtocolRawValue = securityProtocolRawValue
        self.saslMechanismRawValue = saslMechanismRawValue
        self.saslUsername = saslUsername
        self.saslPassword = saslPassword
        self.sslCAPath = sslCAPath
        self.sslCertificatePath = sslCertificatePath
        self.sslKeyPath = sslKeyPath
        self.sslKeyPassword = sslKeyPassword
        self.requestTimeoutMilliseconds = requestTimeoutMilliseconds
        self.enableSSLVerification = enableSSLVerification
        self.sortOrder = sortOrder
        self.createdAt = createdAt
        self.updatedAt = updatedAt
    }
}
