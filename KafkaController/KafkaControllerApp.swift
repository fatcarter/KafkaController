//
//  KafkaControllerApp.swift
//  KafkaController
//
//  Created by 张宇佳 on 2026/4/9.
//

import SwiftUI
import SwiftData
import OSLog

@main
struct KafkaControllerApp: App {
    @StateObject private var languageManager = LanguageManager.shared

    private enum WindowLayout {
        static let designWidth: CGFloat = 1440
        static let designHeight: CGFloat = 900
    }

    var sharedModelContainer: ModelContainer = {
        do {
            return try KafkaPersistentStore.makeModelContainer()
        } catch {
            fatalError("无法初始化 Kafka 配置持久化存储: \(error)")
        }
    }()

    var body: some Scene {
        WindowGroup {
            ContentView()
                .environmentObject(languageManager)
                .environment(\.locale, languageManager.locale)
                .frame(
                    minWidth: WindowLayout.designWidth,
                    minHeight: WindowLayout.designHeight
                )
                .task {
                    await KafkaDebugRunner.runBootstrapCheck()
                }
        }
        .defaultSize(
            width: WindowLayout.designWidth,
            height: WindowLayout.designHeight
        )
        .modelContainer(sharedModelContainer)
    }
}

enum KafkaPersistentStore {
    private static let logger = Logger(subsystem: "cn.fatcarter.KafkaController", category: "Persistence")
    private static let migrationLogKeyword = "KAFKA_CONFIG_MIGRATION"
    private static let applicationSupportFolderName = "KafkaController"
    private static let storeFileName = "KafkaController.store"
    private static let legacyStoreFileName = "default.store"
    private static let legacyMigrationMarkerFileName = ".legacy-default-store-v2.migrated"

    struct MigrationResult: Equatable {
        let legacyRecordCount: Int
        let insertedRecordCount: Int
        let duplicateRecordCount: Int
        let removedFactoryDefault: Bool
    }

    static func makeModelContainer(fileManager: FileManager = .default) throws -> ModelContainer {
        let schema = Schema([
            ClusterConfigurationRecord.self,
        ])
        let applicationSupportDirectory = try applicationSupportDirectory(fileManager: fileManager)
        let storeURL = applicationSupportDirectory
            .appendingPathComponent(applicationSupportFolderName, isDirectory: true)
            .appendingPathComponent(storeFileName, isDirectory: false)

        try fileManager.createDirectory(
            at: storeURL.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        let modelConfiguration = ModelConfiguration(
            applicationSupportFolderName,
            schema: schema,
            url: storeURL,
            cloudKitDatabase: .none
        )

        let modelContainer = try ModelContainer(for: schema, configurations: [modelConfiguration])

        // 迁移失败不能阻断应用启动。保留旧库并在下次启动再次执行，可避免临时文件锁或磁盘异常造成永久数据丢失。
        migrateLegacyDefaultStoreIfAvailable(
            schema: schema,
            targetContainer: modelContainer,
            fileManager: fileManager,
            applicationSupportDirectory: applicationSupportDirectory
        )

        logger.info("Kafka配置持久化 使用固定存储文件 path=\(storeURL.path, privacy: .private)")
        return modelContainer
    }

    private static func applicationSupportDirectory(fileManager: FileManager) throws -> URL {
        try fileManager.url(
            for: .applicationSupportDirectory,
            in: .userDomainMask,
            appropriateFor: nil,
            create: true
        )
    }

    /// 将当前应用沙盒内旧版 `default.store` 的配置幂等合并到固定存储。
    ///
    /// 迁移按完整连接配置去重，不记录配置内容，尤其不会在日志中输出认证信息。
    private static func migrateLegacyDefaultStoreIfAvailable(
        schema: Schema,
        targetContainer: ModelContainer,
        fileManager: FileManager,
        applicationSupportDirectory: URL
    ) {
        let legacyStoreURL = applicationSupportDirectory
            .appendingPathComponent(legacyStoreFileName, isDirectory: false)
        let migrationMarkerURL = applicationSupportDirectory
            .appendingPathComponent(applicationSupportFolderName, isDirectory: true)
            .appendingPathComponent(legacyMigrationMarkerFileName, isDirectory: false)

        guard !fileManager.fileExists(atPath: migrationMarkerURL.path) else {
            logger.info("\(migrationLogKeyword, privacy: .public) 旧配置迁移已完成，跳过旧库读取")
            return
        }

        guard storeFileExists(at: legacyStoreURL, fileManager: fileManager) else {
            logger.info("\(migrationLogKeyword, privacy: .public) 未发现沙盒旧存储，跳过迁移")
            return
        }

        guard isCurrentAppSandboxDirectory(applicationSupportDirectory) else {
            logger.warning("\(migrationLogKeyword, privacy: .public) 当前目录不是本应用沙盒容器，拒绝读取旧存储")
            return
        }

        logger.info("\(migrationLogKeyword, privacy: .public) 开始合并沙盒旧配置")

        do {
            let legacyConfiguration = ModelConfiguration(
                "LegacyKafkaController",
                schema: schema,
                url: legacyStoreURL,
                cloudKitDatabase: .none
            )
            let legacyContainer = try ModelContainer(
                for: schema,
                configurations: [legacyConfiguration]
            )
            let result = try mergeLegacyRecordsIfNeeded(
                targetContainer: targetContainer,
                legacyContainer: legacyContainer,
                migrationMarkerURL: migrationMarkerURL,
                fileManager: fileManager
            )
            logger.info("\(migrationLogKeyword, privacy: .public) 旧配置合并完成 legacyCount=\(result.legacyRecordCount, privacy: .public) insertedCount=\(result.insertedRecordCount, privacy: .public) duplicateCount=\(result.duplicateRecordCount, privacy: .public) removedFactoryDefault=\(result.removedFactoryDefault, privacy: .public)")
        } catch {
            logger.error("\(migrationLogKeyword, privacy: .public) 旧配置合并失败，本次继续使用固定存储并将在下次启动重试 errorType=\(String(describing: type(of: error)), privacy: .public) error=\(error.localizedDescription, privacy: .private)")
        }
    }

    /// 仅在迁移标记不存在时执行合并，并在目标库保存成功后原子写入标记。
    /// 标记保证用户后续编辑或删除配置时，旧库记录不会在下一次启动时重新出现。
    @MainActor
    static func mergeLegacyRecordsIfNeeded(
        targetContainer: ModelContainer,
        legacyContainer: ModelContainer,
        migrationMarkerURL: URL,
        fileManager: FileManager = .default
    ) throws -> MigrationResult {
        guard !fileManager.fileExists(atPath: migrationMarkerURL.path) else {
            return MigrationResult(
                legacyRecordCount: 0,
                insertedRecordCount: 0,
                duplicateRecordCount: 0,
                removedFactoryDefault: false
            )
        }

        let result = try mergeLegacyRecords(
            targetContainer: targetContainer,
            legacyContainer: legacyContainer
        )
        try fileManager.createDirectory(
            at: migrationMarkerURL.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try Data("migration-completed-v2".utf8).write(to: migrationMarkerURL, options: .atomic)
        return result
    }

    /// 执行记录级幂等合并。该方法只在一次 `save()` 中提交删除占位与新增记录，失败时整体回滚。
    @MainActor
    static func mergeLegacyRecords(
        targetContainer: ModelContainer,
        legacyContainer: ModelContainer
    ) throws -> MigrationResult {
        let targetContext = targetContainer.mainContext
        let legacyContext = legacyContainer.mainContext
        let targetRecords = try targetContext.fetch(FetchDescriptor<ClusterConfigurationRecord>())
        let legacyRecords = try legacyContext.fetch(FetchDescriptor<ClusterConfigurationRecord>())

        guard !legacyRecords.isEmpty else {
            return MigrationResult(
                legacyRecordCount: 0,
                insertedRecordCount: 0,
                duplicateRecordCount: 0,
                removedFactoryDefault: false
            )
        }

        let factoryDefaultKey = ConfigurationIdentity(record: .defaultRecord())
        let shouldRemoveFactoryDefault = targetRecords.count == 1
            && ConfigurationIdentity(record: targetRecords[0]) == factoryDefaultKey

        var knownConfigurations = Set(
            targetRecords
                .filter { !shouldRemoveFactoryDefault || $0 !== targetRecords[0] }
                .map(ConfigurationIdentity.init(record:))
        )
        var nextSortOrder = ClusterConfigurationOrdering.nextSortOrder(
            in: targetRecords.filter { !shouldRemoveFactoryDefault || $0 !== targetRecords[0] }
        )
        var insertedRecordCount = 0
        var duplicateRecordCount = 0

        if shouldRemoveFactoryDefault {
            targetContext.delete(targetRecords[0])
        }

        for legacyRecord in ClusterConfigurationOrdering.sorted(legacyRecords) {
            let identity = ConfigurationIdentity(record: legacyRecord)
            guard knownConfigurations.insert(identity).inserted else {
                duplicateRecordCount += 1
                continue
            }

            // SwiftData 模型实例不能跨上下文复用，因此逐字段复制，并显式保留原始创建和更新时间。
            targetContext.insert(copyOf(legacyRecord, sortOrder: nextSortOrder))
            nextSortOrder += 1
            insertedRecordCount += 1
        }

        do {
            try targetContext.save()
        } catch {
            targetContext.rollback()
            throw error
        }

        return MigrationResult(
            legacyRecordCount: legacyRecords.count,
            insertedRecordCount: insertedRecordCount,
            duplicateRecordCount: duplicateRecordCount,
            removedFactoryDefault: shouldRemoveFactoryDefault
        )
    }

    private static func storeFileExists(at storeURL: URL, fileManager: FileManager) -> Bool {
        fileManager.fileExists(atPath: storeURL.path)
    }

    private static func isCurrentAppSandboxDirectory(_ applicationSupportDirectory: URL) -> Bool {
        guard let bundleIdentifier = Bundle.main.bundleIdentifier else {
            return false
        }

        let expectedSuffix = "/Library/Containers/\(bundleIdentifier)/Data/Library/Application Support"
        return applicationSupportDirectory.standardizedFileURL.path.hasSuffix(expectedSuffix)
    }

    private static func copyOf(
        _ record: ClusterConfigurationRecord,
        sortOrder: Int
    ) -> ClusterConfigurationRecord {
        ClusterConfigurationRecord(
            name: record.name,
            bootstrapServers: record.bootstrapServers,
            clientID: record.clientID,
            securityProtocolRawValue: record.securityProtocolRawValue,
            saslMechanismRawValue: record.saslMechanismRawValue,
            saslUsername: record.saslUsername,
            saslPassword: record.saslPassword,
            sslCAPath: record.sslCAPath,
            sslCertificatePath: record.sslCertificatePath,
            sslKeyPath: record.sslKeyPath,
            sslKeyPassword: record.sslKeyPassword,
            requestTimeoutMilliseconds: record.requestTimeoutMilliseconds,
            enableSSLVerification: record.enableSSLVerification,
            sortOrder: sortOrder,
            createdAt: record.createdAt,
            updatedAt: record.updatedAt
        )
    }

    /// 连接配置的完整业务身份，不包含时间字段；相同配置即使保存时间不同也只迁移一次。
    private struct ConfigurationIdentity: Hashable {
        let name: String
        let bootstrapServers: String
        let clientID: String
        let securityProtocolRawValue: String
        let saslMechanismRawValue: String
        let saslUsername: String
        let saslPassword: String
        let sslCAPath: String
        let sslCertificatePath: String
        let sslKeyPath: String
        let sslKeyPassword: String
        let requestTimeoutMilliseconds: Int
        let enableSSLVerification: Bool

        init(record: ClusterConfigurationRecord) {
            name = record.name
            bootstrapServers = record.bootstrapServers
            clientID = record.clientID
            securityProtocolRawValue = record.securityProtocolRawValue
            saslMechanismRawValue = record.saslMechanismRawValue
            saslUsername = record.saslUsername
            saslPassword = record.saslPassword
            sslCAPath = record.sslCAPath
            sslCertificatePath = record.sslCertificatePath
            sslKeyPath = record.sslKeyPath
            sslKeyPassword = record.sslKeyPassword
            requestTimeoutMilliseconds = record.requestTimeoutMilliseconds
            enableSSLVerification = record.enableSSLVerification
        }
    }
}
