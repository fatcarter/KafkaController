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

private enum KafkaPersistentStore {
    private static let logger = Logger(subsystem: "cn.fatcarter.KafkaController", category: "Persistence")
    private static let applicationSupportFolderName = "KafkaController"
    private static let storeFileName = "KafkaController.store"
    private static let legacyStoreFileName = "default.store"
    private static let storeSidecarSuffixes = ["", "-wal", "-shm"]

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
        try migrateLegacyDefaultStoreIfNeeded(
            fileManager: fileManager,
            applicationSupportDirectory: applicationSupportDirectory,
            storeURL: storeURL
        )

        logger.info("Kafka配置持久化 使用存储文件 path=\(storeURL.path, privacy: .public)")

        let modelConfiguration = ModelConfiguration(
            applicationSupportFolderName,
            schema: schema,
            url: storeURL,
            cloudKitDatabase: .none
        )

        return try ModelContainer(for: schema, configurations: [modelConfiguration])
    }

    private static func applicationSupportDirectory(fileManager: FileManager) throws -> URL {
        try fileManager.url(
            for: .applicationSupportDirectory,
            in: .userDomainMask,
            appropriateFor: nil,
            create: true
        )
    }

    // 固定 SwiftData 存储位置，并兼容迁移旧版默认 default.store，避免不同运行入口读写不同文件。
    private static func migrateLegacyDefaultStoreIfNeeded(
        fileManager: FileManager,
        applicationSupportDirectory: URL,
        storeURL: URL
    ) throws {
        guard !storeFileExists(at: storeURL, fileManager: fileManager) else {
            logger.info("Kafka配置持久化 已存在新存储文件，跳过旧库迁移 path=\(storeURL.path, privacy: .public)")
            return
        }

        let legacyStoreURL = applicationSupportDirectory
            .appendingPathComponent(legacyStoreFileName, isDirectory: false)
        guard storeFileExists(at: legacyStoreURL, fileManager: fileManager) else {
            logger.info("Kafka配置持久化 未发现旧默认存储，跳过迁移 path=\(legacyStoreURL.path, privacy: .public)")
            return
        }

        guard isCurrentAppSandboxDirectory(applicationSupportDirectory) else {
            logger.info("Kafka配置持久化 当前目录不是本应用沙盒容器，跳过旧库迁移 path=\(applicationSupportDirectory.path, privacy: .public)")
            return
        }

        logger.info("Kafka配置持久化 开始迁移旧默认存储 source=\(legacyStoreURL.path, privacy: .public) target=\(storeURL.path, privacy: .public)")

        do {
            try copyStoreGroup(
                from: legacyStoreURL,
                to: storeURL,
                fileManager: fileManager
            )
            logger.info("Kafka配置持久化 旧默认存储迁移完成 target=\(storeURL.path, privacy: .public)")
        } catch {
            logger.error("Kafka配置持久化 旧默认存储迁移失败 source=\(legacyStoreURL.path, privacy: .public) target=\(storeURL.path, privacy: .public) error=\(error.localizedDescription, privacy: .public)")
            throw error
        }
    }

    private static func storeFileExists(at storeURL: URL, fileManager: FileManager) -> Bool {
        fileManager.fileExists(atPath: storeURL.path)
    }

    private static func isCurrentAppSandboxDirectory(_ applicationSupportDirectory: URL) -> Bool {
        guard let bundleIdentifier = Bundle.main.bundleIdentifier else {
            return false
        }

        let sandboxMarker = "/Library/Containers/\(bundleIdentifier)/Data/Library/Application Support"
        return applicationSupportDirectory.standardizedFileURL.path.contains(sandboxMarker)
    }

    private static func copyStoreGroup(
        from sourceStoreURL: URL,
        to destinationStoreURL: URL,
        fileManager: FileManager
    ) throws {
        var copiedURLs: [URL] = []

        do {
            for suffix in storeSidecarSuffixes {
                let destinationURL = URL(fileURLWithPath: destinationStoreURL.path + suffix)
                guard fileManager.fileExists(atPath: destinationURL.path) else {
                    continue
                }

                try fileManager.removeItem(at: destinationURL)
            }

            for suffix in storeSidecarSuffixes {
                let sourceURL = URL(fileURLWithPath: sourceStoreURL.path + suffix)
                let destinationURL = URL(fileURLWithPath: destinationStoreURL.path + suffix)

                guard fileManager.fileExists(atPath: sourceURL.path) else {
                    continue
                }

                try fileManager.copyItem(at: sourceURL, to: destinationURL)
                copiedURLs.append(destinationURL)
            }
        } catch {
            for copiedURL in copiedURLs {
                try? fileManager.removeItem(at: copiedURL)
            }
            throw error
        }
    }
}
