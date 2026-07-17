#ifndef KafkaBridge_h
#define KafkaBridge_h

#include <stdint.h>
#include <stdlib.h>

typedef struct KCKafkaClient KCKafkaClient;

typedef struct {
    int32_t identifier;
    const char *host;
    int32_t port;
} KCBrokerInfo;

typedef struct {
    int32_t identifier;
    int32_t leaderBrokerID;
    int64_t lowWatermark;
    int64_t highWatermark;
    int32_t *replicaBrokerIDs;
    int32_t replicaBrokerIDCount;
    int32_t *inSyncReplicaBrokerIDs;
    int32_t inSyncReplicaBrokerIDCount;
} KCPartitionInfo;

typedef struct {
    const char *name;
    int32_t partitionCount;
    KCPartitionInfo *partitions;
} KCTopicInfo;

typedef struct {
    KCBrokerInfo *brokers;
    int32_t brokerCount;
    KCTopicInfo *topics;
    int32_t topicCount;
} KCMetadataSnapshot;

typedef struct {
    const char *name;
    int32_t partitionCount;
} KCTopicSummaryInfo;

typedef struct {
    KCBrokerInfo *brokers;
    int32_t brokerCount;
    KCTopicSummaryInfo *topics;
    int32_t topicCount;
} KCMetadataSummarySnapshot;

typedef struct {
    const char *name;
    const char *value;
    int32_t source;
    int32_t isReadOnly;
    int32_t isDefault;
    int32_t isSensitive;
} KCBrokerConfigEntryInfo;

typedef struct {
    int32_t brokerID;
    KCBrokerConfigEntryInfo *entries;
    int32_t entryCount;
} KCBrokerConfigSnapshot;

typedef struct {
    KCTopicInfo topic;
    int32_t hasTopic;
} KCTopicDetailSnapshot;

typedef struct {
    const char *topic;
    int32_t partition;
} KCTopicPartitionAssignment;

typedef struct {
    const char *consumerID;
    const char *clientID;
    const char *groupInstanceID;
    const char *host;
    KCTopicPartitionAssignment *assignments;
    int32_t assignmentCount;
} KCConsumerMemberInfo;

typedef struct {
    const char *groupID;
    const char *state;
    const char *type;
    const char *partitionAssignor;
    KCTopicInfo *topics;
    int32_t topicCount;
    KCConsumerMemberInfo *members;
    int32_t memberCount;
    struct KCConsumerPartitionStatusInfo *partitionStatuses;
    int32_t partitionStatusCount;
} KCConsumerGroupInfo;

typedef struct KCConsumerPartitionStatusInfo {
    const char *topic;
    int32_t partition;
    const char *consumerID;
    const char *clientID;
    const char *host;
    int64_t committedOffset;
    int64_t highWatermark;
    int64_t lag;
} KCConsumerPartitionStatusInfo;

typedef struct {
    KCConsumerGroupInfo *groups;
    int32_t groupCount;
} KCConsumerGroupSnapshot;

typedef struct {
    const char *groupID;
    const char *state;
    const char *type;
} KCConsumerGroupSummaryInfo;

typedef struct {
    KCConsumerGroupSummaryInfo *groups;
    int32_t groupCount;
} KCConsumerGroupSummarySnapshot;

typedef struct {
    KCConsumerGroupInfo group;
    int32_t hasGroup;
} KCConsumerGroupDetailSnapshot;

typedef enum {
    KCConsumerGroupInitialOffsetEarliest = 0,
    KCConsumerGroupInitialOffsetLatest = 1
} KCConsumerGroupInitialOffset;

typedef enum {
    KCConsumerGroupCreationStrategyAlterOffsets = 0,
    KCConsumerGroupCreationStrategyOffsetCommit = 1
} KCConsumerGroupCreationStrategy;

typedef struct {
    const char *key;
    const char *value;
    int64_t offset;
    int64_t timestamp;
    int32_t partition;
} KCMessageRecord;

typedef struct {
    KCMessageRecord *messages;
    int32_t messageCount;
} KCMessageSnapshot;

KCKafkaClient *kc_kafka_client_create(
    const char *bootstrapServers,
    const char *clientID,
    char *errorBuffer,
    size_t errorBufferSize
);
void kc_kafka_client_destroy(KCKafkaClient *client);
int32_t kc_kafka_client_active_count(void);

int kc_kafka_client_test_connection(KCKafkaClient *client, int timeoutMs, char *errorBuffer, size_t errorBufferSize);
int kc_kafka_client_fetch_metadata(
    KCKafkaClient *client,
    int timeoutMs,
    KCMetadataSnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
);
int kc_kafka_client_fetch_metadata_summary(
    KCKafkaClient *client,
    int timeoutMs,
    KCMetadataSummarySnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
);
int kc_kafka_client_describe_broker_configs(
    KCKafkaClient *client,
    int32_t brokerID,
    int timeoutMs,
    KCBrokerConfigSnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
);
int kc_kafka_client_fetch_topic_detail(
    KCKafkaClient *client,
    const char *topicName,
    int timeoutMs,
    KCTopicDetailSnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
);
int kc_kafka_client_fetch_consumer_groups(
    KCKafkaClient *client,
    int timeoutMs,
    KCConsumerGroupSnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
);
int kc_kafka_client_fetch_consumer_group_summaries(
    KCKafkaClient *client,
    int timeoutMs,
    KCConsumerGroupSummarySnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
);
int kc_kafka_client_describe_consumer_group_summary(
    KCKafkaClient *client,
    const char *groupID,
    int timeoutMs,
    KCConsumerGroupSummarySnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
);
int kc_kafka_client_fetch_consumer_group_detail(
    KCKafkaClient *client,
    const char *groupID,
    int timeoutMs,
    KCConsumerGroupDetailSnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
);
int kc_kafka_client_fetch_partition_messages(
    KCKafkaClient *client,
    const char *topicName,
    int32_t partition,
    int32_t count,
    int useLatest,
    int timeoutMs,
    KCMessageSnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
);
int kc_kafka_client_produce_message(
    KCKafkaClient *client,
    const char *topicName,
    int32_t partition,
    const char *key,
    const char *value,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
);
int kc_kafka_client_create_topic(
    KCKafkaClient *client,
    const char *topicName,
    int32_t partitionCount,
    int16_t replicationFactor,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
);
int kc_kafka_client_delete_topic(
    KCKafkaClient *client,
    const char *topicName,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
);
int kc_kafka_client_create_consumer_group(
    KCKafkaClient *client,
    const char *groupID,
    const char *const *topicNames,
    int32_t topicCount,
    KCConsumerGroupInitialOffset initialOffset,
    int timeoutMs,
    KCConsumerGroupCreationStrategy *creationStrategy,
    char *errorBuffer,
    size_t errorBufferSize
);

void kc_kafka_metadata_free(KCMetadataSnapshot *snapshot);
void kc_kafka_metadata_summary_free(KCMetadataSummarySnapshot *snapshot);
void kc_kafka_broker_config_snapshot_free(KCBrokerConfigSnapshot *snapshot);
void kc_kafka_topic_detail_free(KCTopicDetailSnapshot *snapshot);
void kc_kafka_consumer_groups_free(KCConsumerGroupSnapshot *snapshot);
void kc_kafka_consumer_group_summaries_free(KCConsumerGroupSummarySnapshot *snapshot);
void kc_kafka_consumer_group_detail_free(KCConsumerGroupDetailSnapshot *snapshot);
void kc_kafka_message_snapshot_free(KCMessageSnapshot *snapshot);

#endif
