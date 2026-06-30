import SwiftUI

struct ProduceMessageSheet: View {
    @EnvironmentObject private var languageManager: LanguageManager
    let topic: KafkaTopicInfo
    let onSendMessage: (Int32?, String?, String) async throws -> Void

    @Environment(\.dismiss) private var dismiss

    @State private var selectedPartitionID: Int32?
    @State private var messageKey = ""
    @State private var messageValue = ""
    @State private var isSending = false
    @State private var errorMessage: String?
    @State private var successMessage: String?
    private let cardPadding: CGFloat = 10

    var body: some View {
        NavigationStack {
            ScrollView {
                VStack(alignment: .leading, spacing: 20) {
                    VStack(alignment: .leading, spacing: 10) {
                        Text(languageManager.string("produce.targetTopic"))
                            .font(.subheadline.weight(.medium))
                            .foregroundStyle(.secondary)
                        Text(topic.name)
                            .font(.title2.weight(.semibold))
                            .textSelection(.enabled)
                    }
                    .padding(cardPadding)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .background(.background.secondary.opacity(0.45), in: RoundedRectangle(cornerRadius: 18))

                    VStack(alignment: .leading, spacing: 16) {
                        Text(languageManager.string("produce.target"))
                            .font(.headline)

                        Picker(languageManager.string("produce.partition"), selection: $selectedPartitionID) {
                            Text(languageManager.string("produce.autoAssign")).tag(Optional<Int32>.none)
                            ForEach(topic.partitions.sorted(by: { $0.id < $1.id })) { partition in
                                Text(languageManager.string("produce.partitionValue", partition.id)).tag(Optional(partition.id))
                            }
                        }
                    }
                    .padding(cardPadding)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .background(.background.secondary.opacity(0.2), in: RoundedRectangle(cornerRadius: 18))

                    VStack(alignment: .leading, spacing: 16) {
                        Text(languageManager.string("produce.message"))
                            .font(.headline)

                        TextField(languageManager.string("produce.keyOptional"), text: $messageKey)
                            .textFieldStyle(.roundedBorder)

                        Text(languageManager.string("produce.value"))
                            .font(.subheadline.weight(.medium))
                            .foregroundStyle(.secondary)

                        TextEditor(text: $messageValue)
                            .frame(minHeight: 220)
                            .font(.body.monospaced())
                            .padding(12)
                            .background(Color(nsColor: .textBackgroundColor), in: RoundedRectangle(cornerRadius: 14))
                            .overlay(
                                RoundedRectangle(cornerRadius: 14)
                                    .stroke(Color.accentColor.opacity(0.25), lineWidth: 1)
                            )
                    }
                    .padding(cardPadding)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .background(.background.secondary.opacity(0.2), in: RoundedRectangle(cornerRadius: 18))

                    VStack(alignment: .leading, spacing: 12) {
                        HStack(spacing: 12) {
                            Button(action: sendMessage) {
                                if isSending {
                                    HStack(spacing: 6) {
                                        ProgressView()
                                            .controlSize(.small)
                                        Text(languageManager.string("action.sending"))
                                    }
                                } else {
                                    Label(languageManager.string("action.sendMessage"), systemImage: "paperplane.fill")
                                }
                            }
                            .buttonStyle(.borderedProminent)
                            .tint(.blue)
                            .disabled(isSending || messageValue.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)

                            Button(languageManager.string("action.clear"), action: clearInputs)
                                .disabled(isSending && successMessage == nil && errorMessage == nil)
                        }

                        if let successMessage {
                            Text(successMessage)
                                .foregroundStyle(.green)
                        } else if let errorMessage {
                            Text(errorMessage)
                                .foregroundStyle(.red)
                        } else {
                            Text(languageManager.string("produce.hint"))
                                .foregroundStyle(.secondary)
                        }
                    }
                    .padding(cardPadding)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .background(.background.secondary.opacity(0.2), in: RoundedRectangle(cornerRadius: 18))
                }
                .padding(12)
            }
            .navigationTitle(languageManager.string("sheet.produceMessage.title"))
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button(languageManager.string("action.close")) {
                        dismiss()
                    }
                }
            }
        }
        .frame(minWidth: 720, minHeight: 560)
    }

    private func sendMessage() {
        let trimmedValue = messageValue.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmedValue.isEmpty else { return }

        errorMessage = nil
        successMessage = nil
        isSending = true

        Task {
            do {
                try await onSendMessage(
                    selectedPartitionID,
                    messageKey.trimmingCharacters(in: .whitespacesAndNewlines),
                    trimmedValue
                )

                await MainActor.run {
                    isSending = false
                    successMessage = languageManager.string("produce.success")
                }
            } catch {
                await MainActor.run {
                    errorMessage = error.localizedDescription
                    isSending = false
                }
            }
        }
    }

    private func clearInputs() {
        messageKey = ""
        messageValue = ""
        errorMessage = nil
        successMessage = nil
        selectedPartitionID = nil
    }
}
