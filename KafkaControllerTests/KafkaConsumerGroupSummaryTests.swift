import Testing
@testable import KafkaController

struct KafkaConsumerGroupSummaryTests {
    @Test("Describe 结果补全旧 Broker 缺失的状态和类型")
    func mergesAvailableDescriptionFields() {
        let listed = KafkaConsumerGroupSummary(
            groupID: "order-service",
            state: "Unknown",
            type: "Unknown"
        )
        let described = KafkaConsumerGroupSummary(
            groupID: "order-service",
            state: "Stable",
            type: "Classic"
        )

        let merged = listed.mergingDescription(described)

        #expect(merged.groupID == "order-service")
        #expect(merged.state == "Stable")
        #expect(merged.type == "Classic")
    }

    @Test("Describe 缺失字段不会覆盖列表中的已知信息")
    func preservesKnownFieldsWhenDescriptionIsUnavailable() {
        let listed = KafkaConsumerGroupSummary(
            groupID: "payment-service",
            state: "Stable",
            type: "Consumer"
        )
        let described = KafkaConsumerGroupSummary(
            groupID: "payment-service",
            state: "  ",
            type: "unknown"
        )

        let merged = listed.mergingDescription(described)

        #expect(merged.state == "Stable")
        #expect(merged.type == "Consumer")
    }

    @Test("合并时保留列表项身份")
    func preservesListedGroupIdentity() {
        let listed = KafkaConsumerGroupSummary(
            groupID: "current-group",
            state: "Unknown",
            type: "Unknown"
        )
        let described = KafkaConsumerGroupSummary(
            groupID: "stale-group",
            state: "Empty",
            type: "Classic"
        )

        let merged = listed.mergingDescription(described)

        #expect(merged.groupID == "current-group")
        #expect(merged.state == "Empty")
        #expect(merged.type == "Classic")
    }
}
