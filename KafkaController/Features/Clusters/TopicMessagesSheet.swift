import AppKit
import SwiftUI

struct TopicMessagesSheet: View {
    @EnvironmentObject private var languageManager: LanguageManager
    let topic: KafkaTopicInfo
    let onLoadMessages: (KafkaMessageFetchPosition, Int, Int32?) async throws -> [KafkaMessageRecord]

    @Environment(\.dismiss) private var dismiss

    @State private var fetchPosition: KafkaMessageFetchPosition = .latest
    @State private var messageCountText = "10"
    @State private var selectedPartitionID: Int32?
    @State private var valueFilterText = ""
    @State private var isLoading = false
    @State private var messages: [KafkaMessageRecord] = []
    @State private var errorMessage: String?
    @State private var copiedValue: String?

    private let countRange = 1...500

    var body: some View {
        NavigationStack {
            VStack(spacing: 0) {
                VStack(alignment: .leading, spacing: 16) {
                    HStack(alignment: .top, spacing: 16) {
                        VStack(alignment: .leading, spacing: 8) {
                            Text(languageManager.string("produce.targetTopic"))
                                .font(.subheadline.weight(.medium))
                                .foregroundStyle(.secondary)
                            Text(topic.name)
                                .font(.title2.weight(.semibold))
                                .textSelection(.enabled)
                        }

                        Spacer()

                        Button(action: loadMessages) {
                            if isLoading {
                                HStack(spacing: 6) {
                                    ProgressView()
                                        .controlSize(.small)
                                    Text(languageManager.string("messages.loading"))
                                }
                            } else {
                                Label(languageManager.string("messages.load"), systemImage: "tray.and.arrow.down")
                            }
                        }
                        .buttonStyle(.borderedProminent)
                        .tint(.blue)
                        .disabled(isLoading || validatedMessageCount == nil)
                    }

                    HStack(alignment: .bottom, spacing: 12) {
                        Picker(languageManager.string("messages.position"), selection: $fetchPosition) {
                            ForEach(KafkaMessageFetchPosition.allCases) { position in
                                Text(languageManager.string(position.localizedKey)).tag(position)
                            }
                        }
                        .frame(maxWidth: 220)

                        Picker(languageManager.string("messages.partition"), selection: $selectedPartitionID) {
                            Text(languageManager.string("messages.allPartitions")).tag(Optional<Int32>.none)
                            ForEach(topic.partitions.sorted(by: { $0.id < $1.id })) { partition in
                                Text(languageManager.string("produce.partitionValue", partition.id)).tag(Optional(partition.id))
                            }
                        }
                        .frame(maxWidth: 240)

                        VStack(alignment: .leading, spacing: 6) {
                            Text(languageManager.string("messages.count"))
                                .font(.subheadline.weight(.medium))
                                .foregroundStyle(.secondary)

                            TextField("10", text: $messageCountText)
                                .textFieldStyle(.roundedBorder)
                                .frame(width: 120)
                        }

                        TextField(languageManager.string("messages.filterValue"), text: $valueFilterText)
                            .textFieldStyle(.roundedBorder)
                    }

                    if let errorMessage {
                        Text(errorMessage)
                            .font(.subheadline)
                            .foregroundStyle(.red)
                    } else if let copiedValue {
                        Text(copiedValue)
                            .font(.subheadline)
                            .foregroundStyle(.green)
                    }
                }
                .padding(16)

                Divider()

                if isLoading && messages.isEmpty {
                    ProgressView(languageManager.string("messages.loadingTitle"))
                        .frame(maxWidth: .infinity, maxHeight: .infinity)
                } else if filteredMessages.isEmpty {
                    ContentUnavailableView(
                        messages.isEmpty ? languageManager.string("state.noMessages.title") : languageManager.string("state.noMatchingMessages.title"),
                        systemImage: messages.isEmpty ? "text.line.first.and.arrowtriangle.forward" : "magnifyingglass",
                        description: Text(emptyDescription)
                    )
                    .frame(maxWidth: .infinity, maxHeight: .infinity)
                } else {
                    Table(filteredMessages) {
                        TableColumn(languageManager.string("table.offset")) { message in
                            Text(String(message.offset))
                                .font(.body.monospacedDigit())
                        }
                        TableColumn(languageManager.string("table.partition")) { message in
                            Text(String(message.partition))
                                .font(.body.monospacedDigit())
                        }
                        TableColumn(languageManager.string("table.timestamp")) { message in
                            Text(timestampText(message.timestamp))
                                .font(.body.monospacedDigit())
                                .lineLimit(1)
                        }
                        TableColumn(languageManager.string("table.key")) { message in
                            Text(displayText(message.key))
                                .lineLimit(1)
                                .textSelection(.enabled)
                        }
                        TableColumn(languageManager.string("table.value")) { message in
                            Button {
                                copyValue(message.value)
                            } label: {
                                Text(displayText(message.value))
                                    .lineLimit(1)
                                    .frame(maxWidth: .infinity, alignment: .leading)
                            }
                            .buttonStyle(.plain)
                            .help(languageManager.string("messages.copyHelp"))
                        }
                    }
                }
            }
            .navigationTitle(languageManager.string("sheet.topicMessages.title"))
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button(languageManager.string("action.close")) {
                        dismiss()
                    }
                }
            }
        }
        .frame(minWidth: 980, minHeight: 700)
        .task {
            if messages.isEmpty {
                loadMessages()
            }
        }
    }

    private var validatedMessageCount: Int? {
        guard let count = Int(messageCountText.trimmingCharacters(in: .whitespacesAndNewlines)),
              countRange.contains(count) else {
            return nil
        }

        return count
    }

    private var filteredMessages: [KafkaMessageRecord] {
        let keyword = valueFilterText.trimmingCharacters(in: .whitespacesAndNewlines)

        guard !keyword.isEmpty else {
            return messages
        }

        return messages.filter { message in
            (message.value ?? "").localizedCaseInsensitiveContains(keyword)
        }
    }

    private var emptyDescription: String {
        if messages.isEmpty {
            return languageManager.string("messages.emptyDescription")
        }

        return languageManager.string("messages.filteredDescription")
    }

    private func loadMessages() {
        guard let messageCount = validatedMessageCount else {
            errorMessage = languageManager.string("messages.countValidation")
            return
        }

        errorMessage = nil
        copiedValue = nil
        isLoading = true

        Task {
            do {
                let loadedMessages = try await onLoadMessages(fetchPosition, messageCount, selectedPartitionID)
                await MainActor.run {
                    messages = loadedMessages
                    isLoading = false
                }
            } catch {
                await MainActor.run {
                    errorMessage = error.localizedDescription
                    messages = []
                    isLoading = false
                }
            }
        }
    }

    private func displayText(_ value: String?) -> String {
        guard let value, !value.isEmpty else {
            return "-"
        }

        return value.replacingOccurrences(of: "\n", with: " ")
    }

    private func copyValue(_ value: String?) {
        let text = value ?? ""
        NSPasteboard.general.clearContents()
        NSPasteboard.general.setString(text, forType: .string)
        copiedValue = text.isEmpty ? languageManager.string("messages.emptyCopied") : languageManager.string("messages.valueCopied")
    }

    private func timestampText(_ date: Date?) -> String {
        guard let date else {
            return "-"
        }

        return date.formatted(date: .numeric, time: .standard)
    }
}
