import Testing
@testable import KafkaController

@MainActor
struct KafkaConnectionFeatureTests {
    @Test("Client ID 使用固定前缀和八位 Base62 后缀")
    func generatesExpectedClientIDFormat() {
        var generator = SeededRandomNumberGenerator(seed: 42)

        let identifier = KafkaClientIdentifier.generate(using: &generator)
        let suffix = identifier.dropFirst(KafkaClientIdentifier.prefix.count)
        let base62Characters = Set("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz")

        #expect(identifier.hasPrefix("KafkaController-"))
        #expect(suffix.count == 8)
        #expect(suffix.allSatisfy(base62Characters.contains))
        #expect(KafkaClientIdentifier.isGeneratedIdentifier(identifier))
    }

    @Test("相同确定性随机源生成一致的 Client ID 序列")
    func generatesDeterministicClientIDSequence() {
        var firstGenerator = SeededRandomNumberGenerator(seed: 2_026)
        var secondGenerator = SeededRandomNumberGenerator(seed: 2_026)

        let firstSequence = (0 ..< 3).map { _ in
            KafkaClientIdentifier.generate(using: &firstGenerator)
        }
        let secondSequence = (0 ..< 3).map { _ in
            KafkaClientIdentifier.generate(using: &secondGenerator)
        }

        #expect(firstSequence == secondSequence)
    }

    @Test("新建集群生成合法 Client ID")
    func newClusterGeneratesValidClientID() {
        let configuration = KafkaConnectionConfiguration.newCluster(name: "测试集群")

        #expect(configuration.name == "测试集群")
        #expect(KafkaClientIdentifier.isGeneratedIdentifier(configuration.clientID))
    }

    @Test("连接记录映射保留旧版及自定义 Client ID")
    func recordMappingPreservesExistingClientIDs() {
        let existingClientIDs = ["KafkaController", "inventory-service-client"]

        for clientID in existingClientIDs {
            let record = makeRecord(clientID: clientID)

            #expect(record.connectionConfiguration.clientID == clientID)
        }
    }

    @Test("仅断开和失败状态允许刷新 Client ID")
    func connectionStatusControlsClientIDRegeneration() {
        #expect(KafkaConfigurationViewModel.ClusterConnectionStatus.disconnected.allowsClientIDRegeneration)
        #expect(!KafkaConfigurationViewModel.ClusterConnectionStatus.connecting.allowsClientIDRegeneration)
        #expect(!KafkaConfigurationViewModel.ClusterConnectionStatus.connected.allowsClientIDRegeneration)
        #expect(KafkaConfigurationViewModel.ClusterConnectionStatus.failed("连接失败").allowsClientIDRegeneration)
    }

    @Test("Broker 常见配置优先且其他配置按名称排序")
    func sortsBrokerConfigurationsByPriorityAndName() {
        let entries = [
            makeBrokerEntry(name: "zzz.custom"),
            makeBrokerEntry(name: "listeners"),
            makeBrokerEntry(name: "min.insync.replicas"),
            makeBrokerEntry(name: "aaa.custom"),
            makeBrokerEntry(name: "broker.id"),
            makeBrokerEntry(name: "middle.custom"),
            makeBrokerEntry(name: "advertised.listeners"),
            makeBrokerEntry(name: "node.id")
        ]

        let sortedNames = KafkaBrokerConfigurationOrdering.sorted(entries).map(\.name)

        #expect(sortedNames == [
            "node.id",
            "broker.id",
            "listeners",
            "advertised.listeners",
            "min.insync.replicas",
            "aaa.custom",
            "middle.custom",
            "zzz.custom"
        ])
    }

    private func makeRecord(clientID: String) -> ClusterConfigurationRecord {
        ClusterConfigurationRecord(
            name: "已有集群",
            bootstrapServers: "kafka.example.com:9092",
            clientID: clientID,
            securityProtocolRawValue: "PLAINTEXT",
            saslMechanismRawValue: "PLAIN",
            saslUsername: "",
            saslPassword: "",
            sslCAPath: "",
            sslCertificatePath: "",
            sslKeyPath: "",
            sslKeyPassword: "",
            requestTimeoutMilliseconds: 5_000,
            enableSSLVerification: true
        )
    }

    private func makeBrokerEntry(name: String) -> KafkaBrokerConfigEntry {
        KafkaBrokerConfigEntry(
            name: name,
            value: "value",
            source: 0,
            isReadOnly: false,
            isDefault: false,
            isSensitive: false
        )
    }
}

private struct SeededRandomNumberGenerator: RandomNumberGenerator {
    private var state: UInt64

    init(seed: UInt64) {
        state = seed
    }

    mutating func next() -> UInt64 {
        state = 6_364_136_223_846_793_005 &* state &+ 1_442_695_040_888_963_407
        return state
    }
}
