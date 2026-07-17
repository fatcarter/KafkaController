import Testing
@testable import KafkaController

@MainActor
struct KafkaConsumerGroupCreationRequestTests {
    @Test("规范化 Group ID，并对 Topic 去重排序")
    func normalizesRequest() throws {
        let request = try KafkaConsumerGroupCreationRequest(
            groupID: "  order-service  ",
            topics: ["payments", "orders", "payments"]
        )

        #expect(request.groupID == "order-service")
        #expect(request.topics == ["orders", "payments"])
        #expect(request.initialPosition == .latest)
    }

    @Test("允许显式选择 Earliest")
    func supportsEarliestPosition() throws {
        let request = try KafkaConsumerGroupCreationRequest(
            groupID: "replay-service",
            topics: ["orders"],
            initialPosition: .earliest
        )

        #expect(request.initialPosition == .earliest)
    }

    @Test("拒绝空 Group ID")
    func rejectsEmptyGroupID() {
        #expect(throws: KafkaConsumerGroupCreationValidationError.groupIDRequired) {
            try KafkaConsumerGroupCreationRequest(groupID: "  ", topics: ["orders"])
        }
    }

    @Test("拒绝空 Topic 集合")
    func rejectsEmptyTopics() {
        #expect(throws: KafkaConsumerGroupCreationValidationError.topicRequired) {
            try KafkaConsumerGroupCreationRequest(groupID: "order-service", topics: [])
        }
    }

    @Test("拒绝空白 Topic")
    func rejectsBlankTopic() {
        #expect(throws: KafkaConsumerGroupCreationValidationError.topicRequired) {
            try KafkaConsumerGroupCreationRequest(
                groupID: "order-service",
                topics: ["orders", "  "]
            )
        }
    }

    @Test("拒绝 Kafka 内部 Topic")
    func rejectsInternalTopics() {
        #expect(throws: KafkaConsumerGroupCreationValidationError.internalTopicNotAllowed) {
            try KafkaConsumerGroupCreationRequest(
                groupID: "order-service",
                topics: ["orders", "__consumer_offsets"]
            )
        }
    }

    @Test("拒绝包含空字符的 Group ID")
    func rejectsNullCharacter() {
        #expect(throws: KafkaConsumerGroupCreationValidationError.groupIDContainsNull) {
            try KafkaConsumerGroupCreationRequest(groupID: "order\0service", topics: ["orders"])
        }
    }
}
