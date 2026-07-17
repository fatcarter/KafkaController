//
//  ContentView.swift
//  KafkaController
//
//  Created by 张宇佳 on 2026/4/9.
//

import SwiftUI
import SwiftData
import OSLog

struct ContentView: View {
    private static let logger = Logger(subsystem: "cn.fatcarter.KafkaController", category: "ClusterConfiguration")

    @Environment(\.modelContext) private var modelContext
    @EnvironmentObject private var languageManager: LanguageManager
    @Query private var clusters: [ClusterConfigurationRecord]

    @StateObject private var viewModel = KafkaConfigurationViewModel()
    @State private var selectedClusterID: PersistentIdentifier?
    @State private var selectedSection: ClusterDetailSection = .overview
    @State private var draft = ClusterConfigurationDraft()
    @State private var isCreatingNewCluster = false
    @State private var editingClusterID: PersistentIdentifier?
    @State private var showConfigurationSheet = false
    @State private var formMessage: FormMessage?
    @State private var clusterIDToReveal: PersistentIdentifier?
    @State private var configurationPersistenceError: String?

    private let detailAnimation = Animation.easeInOut(duration: 0.24)

    var body: some View {
        NavigationSplitView {
            ScrollViewReader { proxy in
                List(selection: $selectedClusterID) {
                    ForEach(orderedClusters) { cluster in
                        ClusterListRow(
                            cluster: cluster,
                            status: viewModel.status(for: cluster.persistentModelID),
                            needsReconnect: viewModel.needsReconnect(
                                for: cluster.persistentModelID,
                                configuration: cluster.connectionConfiguration
                            )
                        )
                        .tag(cluster.persistentModelID)
                        .id(cluster.persistentModelID)
                    }
                    .onMove(perform: moveClusters)
                }
                .navigationSplitViewColumnWidth(min: 320, ideal: 420)
                .navigationTitle(languageManager.string("nav.clusters"))
                .toolbar {
                    ToolbarItem {
                        Button {
                            createCluster()
                        } label: {
                            Label(languageManager.string("action.addCluster"), systemImage: "plus")
                        }
                    }
                }
                .onChange(of: clusterIDToReveal) { _, clusterID in
                    guard let clusterID else { return }
                    withAnimation {
                        proxy.scrollTo(clusterID, anchor: .center)
                    }
                    clusterIDToReveal = nil
                }
            }
        } detail: {
            ZStack {
                if let selectedCluster = selectedCluster {
                    ClusterManagementDetailView(
                        cluster: selectedCluster,
                        selectedSection: $selectedSection,
                        connectionStatus: viewModel.status(for: selectedCluster.persistentModelID),
                        metadataSummary: viewModel.metadataSummary(for: selectedCluster.persistentModelID),
                        brokerConfigurations: viewModel.brokerConfigurations(for: selectedCluster.persistentModelID),
                        brokerConfigurationErrors: viewModel.brokerConfigurationErrors(for: selectedCluster.persistentModelID),
                        isRefreshingBrokerConfigurations: viewModel.isRefreshingBrokerConfigurations(for: selectedCluster.persistentModelID),
                        consumerGroups: viewModel.consumerGroupSummaries(for: selectedCluster.persistentModelID),
                        clusterID: selectedCluster.persistentModelID,
                        isRefreshingMetadata: viewModel.isRefreshingMetadata(for: selectedCluster.persistentModelID),
                        topicListError: viewModel.topicListError(for: selectedCluster.persistentModelID),
                        isRefreshingConsumerGroups: viewModel.isRefreshingConsumerGroups(for: selectedCluster.persistentModelID),
                        consumerGroupListError: viewModel.consumerGroupListError(for: selectedCluster.persistentModelID),
                        needsReconnect: viewModel.needsReconnect(
                            for: selectedCluster.persistentModelID,
                            configuration: selectedCluster.connectionConfiguration
                        ),
                        canCancelConnection: viewModel.canCancelConnection(for: selectedCluster.persistentModelID),
                        onConnect: {
                            Task {
                                await viewModel.connect(
                                    clusterID: selectedCluster.persistentModelID,
                                    configuration: selectedCluster.connectionConfiguration
                                )
                                await MainActor.run {
                                    triggerLazyLoadIfNeeded(for: selectedSection)
                                }
                            }
                        },
                        onDisconnect: {
                            viewModel.disconnect(clusterID: selectedCluster.persistentModelID)
                        },
                        onCancelConnection: {
                            viewModel.cancelConnection(clusterID: selectedCluster.persistentModelID)
                        },
                        onRegenerateClientID: {
                            regenerateClientID(for: selectedCluster)
                        },
                        onRefreshClusterOverview: {
                            Task {
                                await viewModel.loadClusterOverview(
                                    clusterID: selectedCluster.persistentModelID,
                                    forceRefresh: true
                                )
                            }
                        },
                        onRefreshTopics: {
                            Task {
                                await viewModel.refreshMetadata(clusterID: selectedCluster.persistentModelID)
                            }
                        },
                        onRefreshConsumerGroups: {
                            Task {
                                await viewModel.refreshConsumerGroups(clusterID: selectedCluster.persistentModelID)
                            }
                        },
                        topicDetailStateForName: { topicName in
                            viewModel.topicDetailState(
                                for: selectedCluster.persistentModelID,
                                topicName: topicName
                            )
                        },
                        onLoadTopicDetail: { clusterID, topicName, forceRefresh in
                            Task {
                                await viewModel.loadTopicDetail(
                                    clusterID: clusterID,
                                    topicName: topicName,
                                    forceRefresh: forceRefresh
                                )
                            }
                        },
                        groupDetailStateForID: { groupID in
                            viewModel.consumerGroupDetailState(
                                for: selectedCluster.persistentModelID,
                                groupID: groupID
                            )
                        },
                        onLoadConsumerGroupDetail: { clusterID, groupID, forceRefresh in
                            Task {
                                await viewModel.loadConsumerGroupDetail(
                                    clusterID: clusterID,
                                    groupID: groupID,
                                    forceRefresh: forceRefresh
                                )
                            }
                        },
                        onLoadConsumerGroupTopics: { clusterID in
                            try await viewModel.loadConsumerGroupTopics(clusterID: clusterID)
                        },
                        onCreateConsumerGroup: { clusterID, request in
                            try await viewModel.createConsumerGroup(
                                clusterID: clusterID,
                                request: request
                            )
                        },
                        onCreateTopic: { clusterID, name, partitionCount, replicationFactor in
                            try await viewModel.createTopic(
                                clusterID: clusterID,
                                name: name,
                                partitionCount: partitionCount,
                                replicationFactor: replicationFactor
                            )
                        },
                        onDeleteTopic: { clusterID, topicName in
                            try await viewModel.deleteTopic(
                                clusterID: clusterID,
                                topicName: topicName
                            )
                        },
                        onLoadTopicMessages: { clusterID, topic, partition, count, position in
                            try await viewModel.fetchTopicMessages(
                                clusterID: clusterID,
                                topic: topic,
                                partition: partition,
                                count: count,
                                position: position
                            )
                        },
                        onProduceMessage: { clusterID, topic, partition, key, value in
                            try await viewModel.produceMessage(
                                clusterID: clusterID,
                                topic: topic,
                                partition: partition,
                                key: key,
                                value: value
                            )
                        },
                        topicConsumerGroupsStateForTopic: { topicName in
                            viewModel.topicConsumerGroupsState(
                                for: selectedCluster.persistentModelID,
                                topicName: topicName
                            )
                        },
                        onLoadTopicConsumerGroups: { clusterID, topicName, forceRefresh in
                            Task {
                                await viewModel.loadTopicConsumerGroups(
                                    clusterID: clusterID,
                                    topicName: topicName,
                                    forceRefresh: forceRefresh
                                )
                            }
                        },
                        onEditConfiguration: {
                            beginEditing(cluster: selectedCluster)
                        },
                        onDeleteCluster: {
                            deleteCluster(selectedCluster)
                        }
                    )
                    .id(selectedCluster.persistentModelID)
                    .transition(.move(edge: .trailing).combined(with: .opacity))
                } else {
                    ContentUnavailableView(
                        languageManager.string("state.noClusterSelected.title"),
                        systemImage: "server.rack",
                        description: Text(languageManager.string("state.noClusterSelected.description"))
                    )
                }
            }
            .animation(detailAnimation, value: selectedClusterID)
        }
        .sheet(isPresented: $showConfigurationSheet) {
            ClusterConfigurationEditorSheet(
                draft: $draft,
                isCreating: isCreatingNewCluster,
                connectionStatus: editingConnectionStatus,
                needsReconnect: editingNeedsReconnect,
                formMessage: formMessage,
                onRegenerateClientID: {
                    draft.clientID = KafkaClientIdentifier.generate()
                },
                onSave: saveCluster,
                onDiscardChanges: discardDraftChanges,
                onClose: closeConfigurationSheet
            )
        }
        .alert(
            languageManager.string("dialog.configurationSaveFailed.title"),
            isPresented: Binding(
                get: { configurationPersistenceError != nil },
                set: { if !$0 { configurationPersistenceError = nil } }
            )
        ) {
            Button(languageManager.string("action.close"), role: .cancel) {
                configurationPersistenceError = nil
            }
        } message: {
            Text(configurationPersistenceError ?? "")
        }
        .task {
            ensureDefaultClusterIfNeeded()
            normalizeClusterOrderIfNeeded()
            if selectedClusterID == nil {
                selectedClusterID = orderedClusters.first?.persistentModelID
            }
        }
        .onChange(of: clusters.count) { _, _ in
            if selectedCluster == nil {
                selectedClusterID = orderedClusters.first?.persistentModelID
            }
        }
        .onChange(of: selectedClusterID) { _, _ in
            selectedSection = .overview
        }
        .onChange(of: selectedSection) { _, newSection in
            triggerLazyLoadIfNeeded(for: newSection)
        }
    }

    private var orderedClusters: [ClusterConfigurationRecord] {
        ClusterConfigurationOrdering.sorted(clusters)
    }

    private var selectedCluster: ClusterConfigurationRecord? {
        guard let selectedClusterID else {
            return orderedClusters.first
        }

        return orderedClusters.first { $0.persistentModelID == selectedClusterID } ?? orderedClusters.first
    }

    private var editingCluster: ClusterConfigurationRecord? {
        guard let editingClusterID else { return nil }
        return clusters.first { $0.persistentModelID == editingClusterID }
    }

    private var editingConnectionStatus: KafkaConfigurationViewModel.ClusterConnectionStatus {
        guard let editingClusterID else {
            return .disconnected
        }
        return viewModel.status(for: editingClusterID)
    }

    private var editingNeedsReconnect: Bool {
        guard let editingClusterID else { return false }
        return viewModel.needsReconnect(for: editingClusterID, configuration: draft.asConfiguration())
    }

    private func ensureDefaultClusterIfNeeded() {
        guard clusters.isEmpty else { return }

        let defaultCluster = ClusterConfigurationRecord.defaultRecord()
        defaultCluster.clientID = KafkaClientIdentifier.generate()
        modelContext.insert(defaultCluster)

        do {
            try modelContext.save()
            selectedClusterID = defaultCluster.persistentModelID
            let storeIdentifier = defaultCluster.persistentModelID.storeIdentifier ?? "unknown"
            Self.logger.info("Kafka配置持久化 默认集群初始化完成 clusterID=\(storeIdentifier, privacy: .public)")
        } catch {
            modelContext.delete(defaultCluster)
            formMessage = .error(error.localizedDescription)
            Self.logger.error("Kafka配置持久化 默认集群初始化失败 error=\(error.localizedDescription, privacy: .public)")
        }
    }

    /// 旧版本没有人工顺序字段。首次加载时按原有更新时间规则生成连续位置，后续不再因编辑配置而改变顺序。
    private func normalizeClusterOrderIfNeeded() {
        guard ClusterConfigurationOrdering.normalize(clusters) else { return }

        do {
            try modelContext.save()
            Self.logger.info("[CLUSTER_REORDER] Cluster顺序归一化完成 clusterCount=\(self.clusters.count, privacy: .public)")
        } catch {
            modelContext.rollback()
            configurationPersistenceError = error.localizedDescription
            Self.logger.error("[CLUSTER_REORDER] Cluster顺序归一化失败 clusterCount=\(self.clusters.count, privacy: .public) error=\(error.localizedDescription, privacy: .private)")
        }
    }

    /// 将 macOS List 的拖拽结果一次性写回所有受影响记录，保证重启应用后顺序保持不变。
    private func moveClusters(fromOffsets source: IndexSet, toOffset destination: Int) {
        let previousOrder = orderedClusters.map(\.persistentModelID)
        let reordered = ClusterConfigurationOrdering.move(
            orderedClusters,
            fromOffsets: source,
            toOffset: destination
        )
        guard reordered.map(\.persistentModelID) != previousOrder else { return }

        Self.logger.info("[CLUSTER_REORDER] 开始保存Cluster拖拽顺序 source=\(String(describing: source), privacy: .public) destination=\(destination, privacy: .public) clusterCount=\(reordered.count, privacy: .public)")
        do {
            try modelContext.save()
            Self.logger.info("[CLUSTER_REORDER] Cluster拖拽顺序保存完成 destination=\(destination, privacy: .public) clusterCount=\(reordered.count, privacy: .public)")
        } catch {
            modelContext.rollback()
            configurationPersistenceError = error.localizedDescription
            Self.logger.error("[CLUSTER_REORDER] Cluster拖拽顺序保存失败 destination=\(destination, privacy: .public) clusterCount=\(reordered.count, privacy: .public) error=\(error.localizedDescription, privacy: .private)")
        }
    }

    private func createCluster() {
        draft = ClusterConfigurationDraft(configuration: .newCluster(name: "New Cluster"))
        editingClusterID = nil
        isCreatingNewCluster = true
        formMessage = .info("form.cluster.createHint")
        showConfigurationSheet = true
    }

    private func beginEditing(cluster: ClusterConfigurationRecord) {
        draft = ClusterConfigurationDraft(configuration: cluster.connectionConfiguration)
        editingClusterID = cluster.persistentModelID
        isCreatingNewCluster = false
        formMessage = nil
        showConfigurationSheet = true
    }

    private func saveCluster() {
        var configuration = draft.asConfiguration()
        guard !configuration.name.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else {
            formMessage = .error("form.cluster.nameRequired")
            return
        }

        guard !configuration.bootstrapServers.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else {
            formMessage = .error("form.cluster.bootstrapRequired")
            return
        }

        if isCreatingNewCluster {
            let record = ClusterConfigurationRecord(configuration: configuration)
            record.sortOrder = ClusterConfigurationOrdering.nextSortOrder(in: clusters)
            modelContext.insert(record)

            do {
                try modelContext.save()
                selectedClusterID = record.persistentModelID
                editingClusterID = record.persistentModelID
                isCreatingNewCluster = false
                selectedSection = .overview
                formMessage = .success("form.cluster.saved")
                clusterIDToReveal = record.persistentModelID
                closeConfigurationSheet()
            } catch {
                modelContext.delete(record)
                formMessage = .error(error.localizedDescription)
            }

            return
        }

        guard let editingCluster else { return }
        if !editingConnectionStatus.allowsClientIDRegeneration {
            configuration.clientID = editingCluster.clientID
        }

        editingCluster.apply(configuration: configuration)

        do {
            try modelContext.save()
            selectedClusterID = editingCluster.persistentModelID
            editingClusterID = editingCluster.persistentModelID
            selectedSection = .overview
            if viewModel.needsReconnect(
                for: editingCluster.persistentModelID,
                configuration: editingCluster.connectionConfiguration
            ) {
                formMessage = .info("form.cluster.reconnectRequired")
            } else {
                formMessage = .success("form.cluster.saved")
            }
            closeConfigurationSheet()
        } catch {
            formMessage = .error(error.localizedDescription)
        }
    }

    private func deleteCluster(_ cluster: ClusterConfigurationRecord) {
        let deletedID = cluster.persistentModelID
        let remainingClusters = orderedClusters.filter { $0.persistentModelID != deletedID }
        for (index, remainingCluster) in remainingClusters.enumerated() {
            remainingCluster.sortOrder = index
        }
        viewModel.disconnect(clusterID: deletedID)
        viewModel.removeClusterState(clusterID: deletedID)
        modelContext.delete(cluster)

        do {
            try modelContext.save()
            selectedClusterID = remainingClusters.first?.persistentModelID
            editingClusterID = nil
            isCreatingNewCluster = false
            selectedSection = .overview
            formMessage = nil
            closeConfigurationSheet()
        } catch {
            formMessage = .error(error.localizedDescription)
        }
    }

    private func discardDraftChanges() {
        if let editingCluster {
            draft = ClusterConfigurationDraft(configuration: editingCluster.connectionConfiguration)
        } else {
            draft = ClusterConfigurationDraft(configuration: .newCluster(name: "New Cluster"))
        }
        formMessage = nil
    }

    private func closeConfigurationSheet() {
        showConfigurationSheet = false
    }

    private func triggerLazyLoadIfNeeded(for section: ClusterDetailSection) {
        guard let selectedCluster else { return }
        let clusterID = selectedCluster.persistentModelID
        let status = viewModel.status(for: clusterID)

        guard status == .connected else { return }

        switch section {
        case .overview:
            guard !viewModel.hasLoadedBrokerConfigurations(for: clusterID),
                  !viewModel.isRefreshingBrokerConfigurations(for: clusterID) else {
                return
            }
            Task {
                await viewModel.loadClusterOverview(clusterID: clusterID)
            }
        case .metadata:
            guard !viewModel.hasLoadedMetadata(for: clusterID),
                  !viewModel.isRefreshingMetadata(for: clusterID) else {
                return
            }

            Task {
                await viewModel.refreshMetadata(clusterID: clusterID)
            }
        case .consumers:
            guard !viewModel.hasLoadedConsumerGroups(for: clusterID),
                  !viewModel.isRefreshingConsumerGroups(for: clusterID) else {
                return
            }

            Task {
                await viewModel.refreshConsumerGroups(clusterID: clusterID)
            }
        }
    }

    private func regenerateClientID(for cluster: ClusterConfigurationRecord) {
        guard viewModel.status(for: cluster.persistentModelID).allowsClientIDRegeneration else {
            return
        }

        let previousClientID = cluster.clientID
        let previousUpdatedAt = cluster.updatedAt
        cluster.clientID = KafkaClientIdentifier.generate()
        cluster.updatedAt = .now
        do {
            try modelContext.save()
            let clusterLogID = cluster.persistentModelID.storeIdentifier ?? "unknown"
            Self.logger.info("Kafka配置持久化 Client ID已重新生成 clusterID=\(clusterLogID, privacy: .public) clientID=\(cluster.clientID, privacy: .public)")
        } catch {
            cluster.clientID = previousClientID
            cluster.updatedAt = previousUpdatedAt
            modelContext.rollback()
            configurationPersistenceError = error.localizedDescription
            let clusterLogID = cluster.persistentModelID.storeIdentifier ?? "unknown"
            Self.logger.error("Kafka配置持久化 Client ID保存失败 clusterID=\(clusterLogID, privacy: .public) error=\(error.localizedDescription, privacy: .private)")
        }
    }
}

#Preview {
    ContentView()
        .modelContainer(for: ClusterConfigurationRecord.self, inMemory: true)
}
