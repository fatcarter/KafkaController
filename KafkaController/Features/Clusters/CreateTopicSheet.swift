import SwiftUI

struct CreateTopicSheet: View {
    @EnvironmentObject private var languageManager: LanguageManager
    let onCreateTopic: (String, Int32, Int16) async throws -> Void

    @Environment(\.dismiss) private var dismiss

    @State private var topicName = ""
    @State private var partitionCount = 3
    @State private var replicationFactor = 1
    @State private var isCreating = false
    @State private var errorMessage: String?
    @State private var successMessage: String?

    var body: some View {
        NavigationStack {
            Form {
                Section(languageManager.string("createTopic.section.topic")) {
                    TextField(languageManager.string("createTopic.name"), text: $topicName)

                    numberInputRow(
                        title: languageManager.string("createTopic.partitionCount"),
                        value: $partitionCount,
                        range: 1...512
                    )

                    numberInputRow(
                        title: languageManager.string("createTopic.replicationFactor"),
                        value: $replicationFactor,
                        range: 1...12
                    )
                }

                Section {
                    if let successMessage {
                        Text(successMessage)
                            .foregroundStyle(.green)
                    } else if let errorMessage {
                        Text(errorMessage)
                            .foregroundStyle(.red)
                    } else {
                        Text(languageManager.string("createTopic.hint"))
                            .foregroundStyle(.secondary)
                    }
                }
            }
            .formStyle(.grouped)
            .navigationTitle(languageManager.string("sheet.createTopic.title"))
            .toolbar {
                ToolbarItem(placement: .confirmationAction) {
                    Button(action: createTopic) {
                        if isCreating {
                            HStack(spacing: 6) {
                                ProgressView()
                                    .controlSize(.small)
                                Text(languageManager.string("action.creating"))
                            }
                        } else {
                            Text(languageManager.string("action.create"))
                        }
                    }
                        .disabled(isCreating || topicName.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
                }
                ToolbarItem(placement: .cancellationAction) {
                    Button(languageManager.string("action.close")) {
                        dismiss()
                    }
                    .disabled(isCreating)
                }
            }
        }
        .frame(minWidth: 520, minHeight: 320)
    }

    @ViewBuilder
    private func numberInputRow(
        title: String,
        value: Binding<Int>,
        range: ClosedRange<Int>
    ) -> some View {
        HStack(spacing: 12) {
            Text(title)
            Spacer()

            Button {
                value.wrappedValue = max(range.lowerBound, value.wrappedValue - 1)
            } label: {
                Image(systemName: "minus")
                    .frame(width: 24, height: 24)
            }
            .disabled(isCreating || value.wrappedValue <= range.lowerBound)

            TextField("", value: value, format: .number)
            .textFieldStyle(.roundedBorder)
            .multilineTextAlignment(.center)
            .frame(width: 84)
            .disabled(isCreating)

            Button {
                value.wrappedValue = min(range.upperBound, value.wrappedValue + 1)
            } label: {
                Image(systemName: "plus")
                    .frame(width: 24, height: 24)
            }
            .disabled(isCreating || value.wrappedValue >= range.upperBound)
        }
    }

    private func createTopic() {
        let trimmedName = topicName.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmedName.isEmpty else { return }

        errorMessage = nil
        successMessage = nil
        isCreating = true

        Task {
            do {
                try await onCreateTopic(trimmedName, Int32(partitionCount), Int16(replicationFactor))
                await MainActor.run {
                    successMessage = languageManager.string("createTopic.success")
                    isCreating = false
                    dismiss()
                }
            } catch {
                await MainActor.run {
                    errorMessage = error.localizedDescription
                    isCreating = false
                }
            }
        }
    }
}
