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
    @Query(sort: \ClusterConfigurationRecord.updatedAt, order: .reverse)
    private var clusters: [ClusterConfigurationRecord]

    @StateObject private var viewModel = KafkaConfigurationViewModel()
    @State private var selectedClusterID: PersistentIdentifier?
    @State private var selectedSection: ClusterDetailSection = .overview
    @State private var draft = ClusterConfigurationDraft()
    @State private var isCreatingNewCluster = false
    @State private var editingClusterID: PersistentIdentifier?
    @State private var showConfigurationSheet = false
    @State private var formMessage: FormMessage?
    @State private var shouldScrollListToTop = false

    private let listTopID = "cluster-list-top"
    private let detailAnimation = Animation.easeInOut(duration: 0.24)

    var body: some View {
        NavigationSplitView {
            ScrollViewReader { proxy in
                List(selection: $selectedClusterID) {
                    Color.clear
                        .frame(height: 0)
                        .id(listTopID)

                    ForEach(clusters) { cluster in
                        ClusterListRow(
                            cluster: cluster,
                            status: viewModel.status(for: cluster.persistentModelID),
                            needsReconnect: viewModel.needsReconnect(
                                for: cluster.persistentModelID,
                                configuration: cluster.connectionConfiguration
                            )
                        )
                        .tag(cluster.persistentModelID)
                    }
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
                .onChange(of: shouldScrollListToTop) { _, shouldScroll in
                    guard shouldScroll else { return }
                    withAnimation {
                        proxy.scrollTo(listTopID, anchor: .top)
                    }
                    shouldScrollListToTop = false
                }
            }
        } detail: {
            ZStack {
                if let selectedCluster = selectedCluster {
                    ClusterManagementDetailView(
                        cluster: selectedCluster,
                        selectedSection: $selectedSection,
                        connectionStatus: viewModel.status(for: selectedCluster.persistentModelID),
                        metadata: viewModel.metadata(for: selectedCluster.persistentModelID),
                        consumerGroups: viewModel.consumerGroups(for: selectedCluster.persistentModelID),
                        clusterID: selectedCluster.persistentModelID,
                        isRefreshingMetadata: viewModel.isRefreshingMetadata(for: selectedCluster.persistentModelID),
                        isRefreshingConsumerGroups: viewModel.isRefreshingConsumerGroups(for: selectedCluster.persistentModelID),
                        hasLoadedConsumerGroups: viewModel.hasLoadedConsumerGroups(for: selectedCluster.persistentModelID),
                        needsReconnect: viewModel.needsReconnect(
                            for: selectedCluster.persistentModelID,
                            configuration: selectedCluster.connectionConfiguration
                        ),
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
                        onRefreshTopic: { clusterID, topicName in
                            try await viewModel.refreshTopic(
                                clusterID: clusterID,
                                topicName: topicName
                            )
                        },
                        onRefreshConsumerGroup: { clusterID, groupID in
                            try await viewModel.refreshConsumerGroup(
                                clusterID: clusterID,
                                groupID: groupID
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
                onSave: saveCluster,
                onDiscardChanges: discardDraftChanges,
                onClose: closeConfigurationSheet
            )
        }
        .task {
            ensureDefaultClusterIfNeeded()
            if selectedClusterID == nil {
                selectedClusterID = clusters.first?.persistentModelID
            }
        }
        .onChange(of: clusters.count) { _, _ in
            if selectedCluster == nil {
                selectedClusterID = clusters.first?.persistentModelID
            }
        }
        .onChange(of: selectedClusterID) { _, _ in
            selectedSection = .overview
        }
        .onChange(of: selectedSection) { _, newSection in
            triggerLazyLoadIfNeeded(for: newSection)
        }
    }

    private var selectedCluster: ClusterConfigurationRecord? {
        guard let selectedClusterID else {
            return clusters.first
        }

        return clusters.first { $0.persistentModelID == selectedClusterID } ?? clusters.first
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

    private func createCluster() {
        draft = ClusterConfigurationDraft(configuration: KafkaConnectionConfiguration(name: "New Cluster"))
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
        let configuration = draft.asConfiguration()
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
            modelContext.insert(record)

            do {
                try modelContext.save()
                selectedClusterID = record.persistentModelID
                editingClusterID = record.persistentModelID
                isCreatingNewCluster = false
                selectedSection = .overview
                formMessage = .success("form.cluster.saved")
                shouldScrollListToTop = true
                closeConfigurationSheet()
            } catch {
                modelContext.delete(record)
                formMessage = .error(error.localizedDescription)
            }

            return
        }

        guard let editingCluster else { return }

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
        viewModel.disconnect(clusterID: deletedID)
        viewModel.removeClusterState(clusterID: deletedID)
        modelContext.delete(cluster)

        do {
            try modelContext.save()
            selectedClusterID = clusters.first { $0.persistentModelID != deletedID }?.persistentModelID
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
            draft = ClusterConfigurationDraft(configuration: KafkaConnectionConfiguration(name: "New Cluster"))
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
            break
        case .metadata:
            guard viewModel.metadata(for: clusterID) == nil,
                  !viewModel.isRefreshingMetadata(for: clusterID) else {
                return
            }

            Task {
                await viewModel.refreshMetadata(clusterID: clusterID)
            }
        case .consumers:
            guard viewModel.consumerGroups(for: clusterID).isEmpty,
                  !viewModel.isRefreshingConsumerGroups(for: clusterID) else {
                return
            }

            Task {
                await viewModel.refreshConsumerGroups(clusterID: clusterID)
            }
        }
    }
}

#Preview {
    ContentView()
        .modelContainer(for: ClusterConfigurationRecord.self, inMemory: true)
}
