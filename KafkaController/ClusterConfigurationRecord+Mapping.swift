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

/// 统一维护 Cluster 的人工顺序，避免视图、创建和迁移流程各自实现不同排序规则。
enum ClusterConfigurationOrdering {
    /// 人工顺序相同时沿用旧版“最近更新优先”的次级规则，保证旧数据首次归一化时顺序稳定。
    static func sorted(_ records: [ClusterConfigurationRecord]) -> [ClusterConfigurationRecord] {
        records.sorted { lhs, rhs in
            if lhs.sortOrder != rhs.sortOrder {
                return lhs.sortOrder < rhs.sortOrder
            }
            if lhs.updatedAt != rhs.updatedAt {
                return lhs.updatedAt > rhs.updatedAt
            }
            if lhs.createdAt != rhs.createdAt {
                return lhs.createdAt > rhs.createdAt
            }
            let nameComparison = lhs.name.localizedStandardCompare(rhs.name)
            if nameComparison != .orderedSame {
                return nameComparison == .orderedAscending
            }
            let serverComparison = lhs.bootstrapServers.localizedStandardCompare(rhs.bootstrapServers)
            if serverComparison != .orderedSame {
                return serverComparison == .orderedAscending
            }
            return lhs.clientID.localizedStandardCompare(rhs.clientID) == .orderedAscending
        }
    }

    /// 将重复、跳号或旧版默认值统一压紧为从 0 开始的连续顺序。
    @discardableResult
    static func normalize(_ records: [ClusterConfigurationRecord]) -> Bool {
        var didChange = false
        for (index, record) in sorted(records).enumerated() where record.sortOrder != index {
            record.sortOrder = index
            didChange = true
        }
        return didChange
    }

    /// 按 SwiftUI `onMove` 的目标位置生成新顺序，并同步回模型供 SwiftData 持久化。
    @discardableResult
    static func move(
        _ records: [ClusterConfigurationRecord],
        fromOffsets source: IndexSet,
        toOffset destination: Int
    ) -> [ClusterConfigurationRecord] {
        var reordered = sorted(records)
        let validOffsets = source.filter(reordered.indices.contains).sorted()
        guard !validOffsets.isEmpty else { return reordered }

        let movingRecords = validOffsets.map { reordered[$0] }
        for offset in validOffsets.reversed() {
            reordered.remove(at: offset)
        }

        let removedBeforeDestination = validOffsets.filter { $0 < destination }.count
        let insertionIndex = min(
            max(destination - removedBeforeDestination, reordered.startIndex),
            reordered.endIndex
        )
        reordered.insert(contentsOf: movingRecords, at: insertionIndex)

        for (index, record) in reordered.enumerated() {
            record.sortOrder = index
        }
        return reordered
    }

    static func nextSortOrder(in records: [ClusterConfigurationRecord]) -> Int {
        (records.map(\.sortOrder).max() ?? -1) + 1
    }
}
