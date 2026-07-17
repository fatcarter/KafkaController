import Foundation
import SwiftData
import Testing
@testable import KafkaController

@Suite(.serialized)
@MainActor
struct KafkaConnectionLifecycleTests {
    @Test("真实连接请求超时后释放客户端和 Socket")
    func timedOutConnectionReleasesClientAndSocket() async throws {
        let initialClientCount = kc_kafka_client_active_count()

        let didFail = try await runTimedOutConnection()

        #expect(didFail)
        #expect(await waitForActiveClientCount(initialClientCount))
    }

    @Test("取消后立即重连使用新客户端，旧结果不会覆盖新连接")
    func cancelThenReconnectDiscardsLateResultAndReleasesClients() async throws {
        let probe = ConnectionProbe()
        let initialClientCount = kc_kafka_client_active_count()
        let viewModel = KafkaConfigurationViewModel(
            connectionCancelDelay: .zero,
            connectionTester: { client in
                try await probe.testConnection(client)
            }
        )
        let cluster = ClusterConfigurationRecord(
            configuration: .newCluster(name: "连接生命周期测试")
        )
        let clusterID = cluster.persistentModelID
        var configuration = cluster.connectionConfiguration
        configuration.bootstrapServers = "127.0.0.1:1"

        let firstConnection = Task {
            await viewModel.connect(clusterID: clusterID, configuration: configuration)
        }
        #expect(await waitForCallCount(1, probe: probe))
        #expect(await waitForCancellationAvailability(viewModel, clusterID: clusterID))

        viewModel.cancelConnection(clusterID: clusterID)
        #expect(viewModel.status(for: clusterID) == .disconnected)

        let secondConnection = Task {
            await viewModel.connect(clusterID: clusterID, configuration: configuration)
        }
        #expect(await waitForCallCount(2, probe: probe))
        let clientIdentifiers = await probe.clientIdentifiers
        #expect(clientIdentifiers.count == 2)
        #expect(clientIdentifiers[0] != clientIdentifiers[1])

        await probe.succeed(at: 1)
        await secondConnection.value
        #expect(viewModel.status(for: clusterID) == .connected)

        await probe.fail(at: 0)
        await firstConnection.value
        #expect(viewModel.status(for: clusterID) == .connected)

        viewModel.disconnect(clusterID: clusterID)
        #expect(await waitForActiveClientCount(initialClientCount))
    }

    private func waitForCallCount(_ expectedCount: Int, probe: ConnectionProbe) async -> Bool {
        for _ in 0 ..< 1_000 {
            if await probe.callCount >= expectedCount {
                return true
            }
            await Task.yield()
        }
        return false
    }

    private func waitForCancellationAvailability(
        _ viewModel: KafkaConfigurationViewModel,
        clusterID: PersistentIdentifier
    ) async -> Bool {
        for _ in 0 ..< 1_000 {
            if viewModel.canCancelConnection(for: clusterID) {
                return true
            }
            await Task.yield()
        }
        return false
    }

    private func waitForActiveClientCount(_ expectedCount: Int32) async -> Bool {
        for _ in 0 ..< 500 {
            if kc_kafka_client_active_count() == expectedCount {
                return true
            }
            try? await Task.sleep(for: .milliseconds(10))
        }
        return false
    }

    private func runTimedOutConnection() async throws -> Bool {
        let client = try KafkaClient(
            config: KafkaConfig(
                bootstrapServers: "192.0.2.1:9092",
                clientID: KafkaClientIdentifier.generate()
            ),
            timeoutMilliseconds: 100
        )
        do {
            try await client.testConnection()
            return false
        } catch {
            return true
        }
    }
}

private actor ConnectionProbe {
    private struct Invocation {
        let clientIdentifier: ObjectIdentifier
        var continuation: CheckedContinuation<Void, Error>?
    }

    private var invocations: [Invocation] = []

    var callCount: Int {
        invocations.count
    }

    var clientIdentifiers: [ObjectIdentifier] {
        invocations.map(\.clientIdentifier)
    }

    func testConnection(_ client: KafkaClient) async throws {
        let clientIdentifier = ObjectIdentifier(client)
        try await withCheckedThrowingContinuation { continuation in
            invocations.append(
                Invocation(
                    clientIdentifier: clientIdentifier,
                    continuation: continuation
                )
            )
        }
    }

    func succeed(at index: Int) {
        let continuation = takeContinuation(at: index)
        continuation?.resume()
    }

    func fail(at index: Int) {
        let continuation = takeContinuation(at: index)
        continuation?.resume(throwing: ProbeError.connectionFailed)
    }

    private func takeContinuation(at index: Int) -> CheckedContinuation<Void, Error>? {
        guard invocations.indices.contains(index) else { return nil }
        let continuation = invocations[index].continuation
        invocations[index].continuation = nil
        return continuation
    }
}

private enum ProbeError: LocalizedError {
    case connectionFailed

    var errorDescription: String? {
        "受控旧连接失败"
    }
}
