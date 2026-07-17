import SwiftUI

struct ClusterConfigurationEditorSheet: View {
    @EnvironmentObject private var languageManager: LanguageManager
    @Binding var draft: ClusterConfigurationDraft

    let isCreating: Bool
    let connectionStatus: KafkaConfigurationViewModel.ClusterConnectionStatus
    let needsReconnect: Bool
    let formMessage: FormMessage?
    let onRegenerateClientID: () -> Void
    let onSave: () -> Void
    let onDiscardChanges: () -> Void
    let onClose: () -> Void

    @State private var showAdvancedConfiguration = false

    var body: some View {
        NavigationStack {
            Form {
                if connectionStatus == .connected || needsReconnect {
                    Section {
                        Text(languageManager.string("config.editRuntimeHint"))
                            .foregroundStyle(.orange)
                    }
                }

                Section(languageManager.string("config.section.cluster")) {
                    TextField(languageManager.string("config.name"), text: $draft.name)
                    TextField(languageManager.string("overview.bootstrapServers"), text: $draft.bootstrapServers)
                }

                Section(languageManager.string("config.common")) {
                    LabeledContent(languageManager.string("overview.clientID")) {
                        HStack(spacing: 8) {
                            TextField(
                                languageManager.string("overview.clientID"),
                                text: $draft.clientID
                            )
                            .labelsHidden()
                            .textFieldStyle(.plain)
                            .disabled(!connectionStatus.allowsClientIDRegeneration)
                            Button(action: onRegenerateClientID) {
                                Image(systemName: "arrow.clockwise")
                            }
                            .buttonStyle(.borderless)
                            .disabled(!connectionStatus.allowsClientIDRegeneration)
                            .help(languageManager.string("action.regenerateClientID"))
                            .accessibilityLabel(languageManager.string("action.regenerateClientID"))
                        }
                    }
                    if !connectionStatus.allowsClientIDRegeneration {
                        Text(languageManager.string("overview.clientIDLocked"))
                            .font(.caption)
                            .foregroundStyle(.secondary)
                    }
                }

                Section {
                    DisclosureGroup(languageManager.string("config.more"), isExpanded: $showAdvancedConfiguration) {
                        VStack(alignment: .leading, spacing: 16) {
                            Picker(languageManager.string("config.securityProtocol"), selection: $draft.securityProtocol) {
                                ForEach(KafkaSecurityProtocol.allCases) { protocolOption in
                                    Text(protocolOption.rawValue).tag(protocolOption)
                                }
                            }

                            Picker(languageManager.string("config.saslMechanism"), selection: $draft.saslMechanism) {
                                ForEach(KafkaSASLMechanism.allCases) { mechanism in
                                    Text(mechanism.rawValue).tag(mechanism)
                                }
                            }

                            TextField(languageManager.string("config.saslUsername"), text: $draft.saslUsername)
                            SecureField(languageManager.string("config.saslPassword"), text: $draft.saslPassword)

                            Toggle(languageManager.string("config.enableSSLVerification"), isOn: $draft.enableSSLVerification)
                            TextField(languageManager.string("config.caPath"), text: $draft.sslCAPath)
                            TextField(languageManager.string("config.clientCertPath"), text: $draft.sslCertificatePath)
                            TextField(languageManager.string("config.clientKeyPath"), text: $draft.sslKeyPath)
                            SecureField(languageManager.string("config.clientKeyPassword"), text: $draft.sslKeyPassword)

                            Stepper(value: $draft.requestTimeoutMilliseconds, in: 1_000...120_000, step: 1_000) {
                                LabeledContent(languageManager.string("config.requestTimeout"), value: languageManager.string("overview.requestTimeoutValue", draft.requestTimeoutMilliseconds))
                            }

                            Text(languageManager.string("config.customParamsLater"))
                                .foregroundStyle(.secondary)
                        }
                    }
                }

                if let formMessage {
                    Section {
                        Text(languageManager.string(formMessage.messageKey))
                            .foregroundStyle(formMessage.level.color)
                    }
                } else {
                    Section {
                        Text(languageManager.string("config.requiredHint"))
                            .foregroundStyle(.secondary)
                    }
                }
            }
            .formStyle(.grouped)
            .navigationTitle(isCreating ? languageManager.string("sheet.createCluster.title") : languageManager.string("sheet.editConfiguration.title"))
            .toolbar {
                ToolbarItem(placement: .confirmationAction) {
                    Button(isCreating ? languageManager.string("action.createCluster") : languageManager.string("action.saveChanges"), action: onSave)
                }
                ToolbarItem(placement: .cancellationAction) {
                    Button(languageManager.string("action.close")) {
                        onDiscardChanges()
                        onClose()
                    }
                }
            }
        }
        .frame(minWidth: 760, minHeight: 620)
        .presentationDetents([.large])
    }
}
