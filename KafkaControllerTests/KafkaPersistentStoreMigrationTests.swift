import Foundation
import SwiftData
import Testing
@testable import KafkaController

@MainActor
struct KafkaPersistentStoreMigrationTests {
    @Test("旧库非空时移除唯一出厂占位，并保留旧记录时间")
    func replacesFactoryDefaultAndPreservesDates() throws {
        let targetContainer = try makeContainer()
        let legacyContainer = try makeContainer()
        let createdAt = Date(timeIntervalSince1970: 1_700_000_000)
        let updatedAt = Date(timeIntervalSince1970: 1_700_000_123)

        targetContainer.mainContext.insert(ClusterConfigurationRecord.defaultRecord())
        legacyContainer.mainContext.insert(
            makeRecord(
                name: "生产集群",
                bootstrapServers: "kafka.internal:9092",
                createdAt: createdAt,
                updatedAt: updatedAt
            )
        )
        try targetContainer.mainContext.save()
        try legacyContainer.mainContext.save()

        let result = try KafkaPersistentStore.mergeLegacyRecords(
            targetContainer: targetContainer,
            legacyContainer: legacyContainer
        )
        let records = try fetchRecords(from: targetContainer)

        #expect(result.removedFactoryDefault)
        #expect(result.insertedRecordCount == 1)
        #expect(records.count == 1)
        #expect(records[0].name == "生产集群")
        #expect(records[0].sortOrder == 0)
        #expect(records[0].createdAt == createdAt)
        #expect(records[0].updatedAt == updatedAt)
    }

    @Test("完整配置幂等去重，内容不同的记录不互相覆盖")
    func mergesIdempotentlyWithoutOverwritingDifferentRecords() throws {
        let targetContainer = try makeContainer()
        let legacyContainer = try makeContainer()
        let targetRecord = makeRecord(name: "现有集群", bootstrapServers: "existing:9092")
        let duplicateRecord = makeRecord(
            name: "现有集群",
            bootstrapServers: "existing:9092",
            createdAt: Date(timeIntervalSince1970: 10),
            updatedAt: Date(timeIntervalSince1970: 20)
        )
        let newRecord = makeRecord(name: "旧库集群", bootstrapServers: "legacy:9092")

        targetContainer.mainContext.insert(targetRecord)
        legacyContainer.mainContext.insert(duplicateRecord)
        legacyContainer.mainContext.insert(newRecord)
        try targetContainer.mainContext.save()
        try legacyContainer.mainContext.save()

        let firstResult = try KafkaPersistentStore.mergeLegacyRecords(
            targetContainer: targetContainer,
            legacyContainer: legacyContainer
        )
        let secondResult = try KafkaPersistentStore.mergeLegacyRecords(
            targetContainer: targetContainer,
            legacyContainer: legacyContainer
        )
        let records = try fetchRecords(from: targetContainer)

        #expect(firstResult.insertedRecordCount == 1)
        #expect(firstResult.duplicateRecordCount == 1)
        #expect(secondResult.insertedRecordCount == 0)
        #expect(secondResult.duplicateRecordCount == 2)
        #expect(Set(records.map(\.name)) == ["现有集群", "旧库集群"])
        #expect(ClusterConfigurationOrdering.sorted(records).map(\.name) == ["现有集群", "旧库集群"])
        #expect(ClusterConfigurationOrdering.sorted(records).map(\.sortOrder) == [0, 1])
    }

    @Test("迁移成功写入标记，用户删除配置后旧记录不会复活")
    func migrationMarkerPreventsDeletedRecordsFromReturning() throws {
        let targetContainer = try makeContainer()
        let legacyContainer = try makeContainer()
        let markerDirectory = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let markerURL = markerDirectory.appendingPathComponent("migration.completed")
        defer { try? FileManager.default.removeItem(at: markerDirectory) }

        legacyContainer.mainContext.insert(
            makeRecord(name: "旧库集群", bootstrapServers: "legacy:9092")
        )
        try legacyContainer.mainContext.save()

        let firstResult = try KafkaPersistentStore.mergeLegacyRecordsIfNeeded(
            targetContainer: targetContainer,
            legacyContainer: legacyContainer,
            migrationMarkerURL: markerURL
        )
        let migratedRecord = try #require(fetchRecords(from: targetContainer).first)
        targetContainer.mainContext.delete(migratedRecord)
        try targetContainer.mainContext.save()

        let secondResult = try KafkaPersistentStore.mergeLegacyRecordsIfNeeded(
            targetContainer: targetContainer,
            legacyContainer: legacyContainer,
            migrationMarkerURL: markerURL
        )

        #expect(firstResult.insertedRecordCount == 1)
        #expect(secondResult.insertedRecordCount == 0)
        #expect(try fetchRecords(from: targetContainer).isEmpty)
        #expect(FileManager.default.fileExists(atPath: markerURL.path))
    }

    private func makeContainer() throws -> ModelContainer {
        let schema = Schema([ClusterConfigurationRecord.self])
        let configuration = ModelConfiguration(
            UUID().uuidString,
            schema: schema,
            isStoredInMemoryOnly: true,
            cloudKitDatabase: .none
        )
        return try ModelContainer(for: schema, configurations: [configuration])
    }

    private func fetchRecords(from container: ModelContainer) throws -> [ClusterConfigurationRecord] {
        try container.mainContext.fetch(FetchDescriptor<ClusterConfigurationRecord>())
    }

    private func makeRecord(
        name: String,
        bootstrapServers: String,
        createdAt: Date = Date(timeIntervalSince1970: 100),
        updatedAt: Date = Date(timeIntervalSince1970: 200)
    ) -> ClusterConfigurationRecord {
        ClusterConfigurationRecord(
            name: name,
            bootstrapServers: bootstrapServers,
            clientID: "KafkaController",
            securityProtocolRawValue: "PLAINTEXT",
            saslMechanismRawValue: "PLAIN",
            saslUsername: "",
            saslPassword: "",
            sslCAPath: "",
            sslCertificatePath: "",
            sslKeyPath: "",
            sslKeyPassword: "",
            requestTimeoutMilliseconds: 5_000,
            enableSSLVerification: true,
            createdAt: createdAt,
            updatedAt: updatedAt
        )
    }
}
