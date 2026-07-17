import SwiftUI

struct CreateConsumerGroupSheet: View {
    @EnvironmentObject private var languageManager: LanguageManager
    @Environment(\.dismiss) private var dismiss

    let existingGroupIDs: Set<String>
    let onLoadTopics: () async throws -> [KafkaTopicSummary]
    let onCreateConsumerGroup: (KafkaConsumerGroupCreationRequest) async throws -> KafkaConsumerGroupCreationResult
    let onSelectCreatedGroup: (String) -> Void

    @State private var groupID = ""
    @State private var initialPosition = KafkaConsumerGroupInitialPosition.latest
    @State private var topics: [KafkaTopicSummary] = []
    @State private var selectedTopicNames: Set<String> = []
    @State private var topicSearchText = ""
    @State private var isLoadingTopics = false
    @State private var isCreating = false
    @State private var didCreate = false
    @State private var topicLoadError: String?
    @State private var operationError: String?
    @State private var successMessage: String?

    var body: some View {
        NavigationStack {
            Form {
                Section(languageManager.string("createConsumerGroup.section.group")) {
                    TextField(languageManager.string("createConsumerGroup.groupID"), text: $groupID)
                        .disabled(isCreating || didCreate)

                    if isDuplicateGroupID {
                        Text(languageManager.string("createConsumerGroup.validation.duplicateGroup", normalizedGroupID))
                            .font(.caption)
                            .foregroundStyle(.red)
                    }

                    Picker(
                        languageManager.string("createConsumerGroup.initialPosition"),
                        selection: $initialPosition
                    ) {
                        ForEach(KafkaConsumerGroupInitialPosition.allCases) { position in
                            Text(languageManager.string(position.localizedKey)).tag(position)
                        }
                    }
                    .pickerStyle(.segmented)
                    .disabled(isCreating || didCreate)
                }

                Section(languageManager.string("createConsumerGroup.section.topics")) {
                    HStack(spacing: 8) {
                        TextField(
                            languageManager.string("createConsumerGroup.searchTopics"),
                            text: $topicSearchText
                        )
                        .textFieldStyle(.roundedBorder)
                        .disabled(isLoadingTopics || isCreating || didCreate)

                        Button {
                            Task {
                                await loadTopics()
                            }
                        } label: {
                            Image(systemName: "arrow.clockwise")
                                .frame(width: 24, height: 24)
                        }
                        .disabled(isLoadingTopics || isCreating || didCreate)
                        .help(languageManager.string("action.refresh"))
                    }

                    HStack(spacing: 12) {
                        Text(languageManager.string("createConsumerGroup.selectedCount", selectedTopicNames.count))
                            .font(.caption)
                            .foregroundStyle(.secondary)

                        Spacer()

                        Button(languageManager.string("action.selectAll")) {
                            selectedTopicNames.formUnion(filteredTopics.map(\.name))
                        }
                        .disabled(filteredTopics.isEmpty || isCreating || didCreate)

                        Button(languageManager.string("action.clearSelection")) {
                            selectedTopicNames.removeAll()
                        }
                        .disabled(selectedTopicNames.isEmpty || isCreating || didCreate)
                    }

                    topicSelectionContent
                        .frame(minHeight: 250, maxHeight: 300)
                }

                if let successMessage {
                    Section {
                        Label(successMessage, systemImage: "checkmark.circle.fill")
                            .foregroundStyle(.green)
                    }
                } else if let operationError {
                    Section {
                        Label(operationError, systemImage: "exclamationmark.triangle.fill")
                            .foregroundStyle(.red)
                    }
                }
            }
            .formStyle(.grouped)
            .navigationTitle(languageManager.string("sheet.createConsumerGroup.title"))
            .toolbar {
                ToolbarItem(placement: .confirmationAction) {
                    Button(action: createConsumerGroup) {
                        if isCreating {
                            HStack(spacing: 6) {
                                ProgressView()
                                    .controlSize(.small)
                                Text(languageManager.string("action.creating"))
                            }
                        } else if didCreate {
                            Text(languageManager.string("createConsumerGroup.created"))
                        } else {
                            Text(languageManager.string("action.create"))
                        }
                    }
                    .disabled(!canCreate)
                }

                ToolbarItem(placement: .cancellationAction) {
                    Button(languageManager.string("action.close")) {
                        dismiss()
                    }
                    .disabled(isCreating)
                }
            }
        }
        .frame(minWidth: 640, minHeight: 600)
        .interactiveDismissDisabled(isCreating)
        .task {
            await loadTopics()
        }
    }

    @ViewBuilder
    private var topicSelectionContent: some View {
        if isLoadingTopics {
            ProgressView(languageManager.string("createConsumerGroup.loadingTopics"))
                .frame(maxWidth: .infinity, maxHeight: .infinity)
        } else if let topicLoadError {
            ContentUnavailableView {
                Label(
                    languageManager.string("createConsumerGroup.loadFailed"),
                    systemImage: "exclamationmark.triangle"
                )
            } description: {
                Text(topicLoadError)
            } actions: {
                Button(languageManager.string("action.retry")) {
                    Task {
                        await loadTopics()
                    }
                }
            }
        } else if filteredTopics.isEmpty {
            ContentUnavailableView {
                Label(
                    languageManager.string("createConsumerGroup.noTopics"),
                    systemImage: topicSearchText.isEmpty ? "tray" : "magnifyingglass"
                )
            } description: {
                Text(languageManager.string(
                    topicSearchText.isEmpty
                        ? "createConsumerGroup.noTopicsDescription"
                        : "createConsumerGroup.noMatchingTopics"
                ))
            }
        } else {
            ScrollView {
                LazyVStack(alignment: .leading, spacing: 0) {
                    ForEach(filteredTopics) { topic in
                        Toggle(isOn: topicSelectionBinding(for: topic.name)) {
                            VStack(alignment: .leading, spacing: 3) {
                                Text(topic.name)
                                    .lineLimit(1)
                                    .help(topic.name)

                                Text(languageManager.string(
                                    "createConsumerGroup.partitionCount",
                                    topic.partitionCount
                                ))
                                .font(.caption)
                                .foregroundStyle(.secondary)
                            }
                            .frame(maxWidth: .infinity, alignment: .leading)
                        }
                        .toggleStyle(.checkbox)
                        .disabled(isCreating || didCreate)
                        .padding(.vertical, 7)

                        Divider()
                    }
                }
            }
        }
    }

    private var normalizedGroupID: String {
        groupID.trimmingCharacters(in: .whitespacesAndNewlines)
    }

    private var isDuplicateGroupID: Bool {
        !normalizedGroupID.isEmpty && existingGroupIDs.contains(normalizedGroupID)
    }

    private var filteredTopics: [KafkaTopicSummary] {
        let keyword = topicSearchText.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !keyword.isEmpty else { return topics }

        return topics.filter { topic in
            topic.name.localizedCaseInsensitiveContains(keyword)
        }
    }

    private var validatedRequest: KafkaConsumerGroupCreationRequest? {
        guard !isDuplicateGroupID else { return nil }
        return try? KafkaConsumerGroupCreationRequest(
            groupID: groupID,
            topics: Array(selectedTopicNames),
            initialPosition: initialPosition
        )
    }

    private var canCreate: Bool {
        !isLoadingTopics && !isCreating && !didCreate && validatedRequest != nil
    }

    private func topicSelectionBinding(for topicName: String) -> Binding<Bool> {
        Binding(
            get: { selectedTopicNames.contains(topicName) },
            set: { isSelected in
                if isSelected {
                    selectedTopicNames.insert(topicName)
                } else {
                    selectedTopicNames.remove(topicName)
                }
            }
        )
    }

    private func loadTopics() async {
        topicLoadError = nil
        isLoadingTopics = true

        do {
            let loadedTopics = try await onLoadTopics()
            topics = loadedTopics.filter { !$0.name.hasPrefix("__") }
            selectedTopicNames.formIntersection(Set(topics.map(\.name)))
            isLoadingTopics = false
        } catch {
            topicLoadError = error.localizedDescription
            isLoadingTopics = false
        }
    }

    private func createConsumerGroup() {
        guard let request = validatedRequest else { return }

        operationError = nil
        successMessage = nil
        isCreating = true

        Task {
            do {
                let result = try await onCreateConsumerGroup(request)
                switch result {
                case let .created(groupID, _):
                    onSelectCreatedGroup(groupID)
                    dismiss()
                case let .createdNeedsRefresh(_, _, message):
                    successMessage = message
                    didCreate = true
                    isCreating = false
                }
            } catch {
                operationError = error.localizedDescription
                isCreating = false
            }
        }
    }
}
