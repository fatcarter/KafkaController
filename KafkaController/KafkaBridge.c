#include "KafkaBridge.h"

#include <inttypes.h>
#include <limits.h>
#include <librdkafka/rdkafka.h>
#include <stdbool.h>
#include <stdatomic.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

struct KCKafkaClient {
    rd_kafka_t *handle;
    char *bootstrapServers;
    char *clientID;
};

/* 用于验证异步销毁最终完成；计数归零意味着所有主 handle 的 rd_kafka_destroy 已经返回。 */
static atomic_int_least32_t kc_active_client_count = 0;

static void kc_write_error(char *buffer, size_t bufferSize, const char *message) {
    if (buffer == NULL || bufferSize == 0) {
        return;
    }

    const char *fallback = message != NULL ? message : "Unknown Kafka error";
    snprintf(buffer, bufferSize, "%s", fallback);
}

static char *kc_duplicate_string(const char *source) {
    if (source == NULL) {
        return NULL;
    }

    size_t length = strlen(source) + 1;
    char *copy = (char *)malloc(length);
    if (copy != NULL) {
        memcpy(copy, source, length);
    }
    return copy;
}

static void kc_consumer_group_snapshot_reset(KCConsumerGroupSnapshot *snapshot) {
    if (snapshot == NULL) {
        return;
    }

    snapshot->groups = NULL;
    snapshot->groupCount = 0;
}

static rd_kafka_event_t *kc_wait_for_admin_result(
    rd_kafka_queue_t *queue,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
) {
    rd_kafka_event_t *event = rd_kafka_queue_poll(queue, timeoutMs);
    if (event == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka admin request timed out");
        return NULL;
    }

    if (rd_kafka_event_error(event) != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_event_error_string(event));
        rd_kafka_event_destroy(event);
        return NULL;
    }

    return event;
}

static int kc_add_unique_topic(
    KCTopicInfo **topicsPtr,
    int *capacity,
    int count,
    const char *topicName
) {
    if (topicName == NULL) {
        return count;
    }

    KCTopicInfo *topics = topicsPtr != NULL ? *topicsPtr : NULL;

    for (int i = 0; i < count; i++) {
        if (topics[i].name != NULL && strcmp(topics[i].name, topicName) == 0) {
            topics[i].partitionCount += 1;
            return count;
        }
    }

    if (count >= *capacity) {
        int newCapacity = *capacity > 0 ? *capacity * 2 : 4;
        KCTopicInfo *resizedTopics = (KCTopicInfo *)realloc(topics, (size_t)newCapacity * sizeof(KCTopicInfo));
        if (resizedTopics == NULL) {
            return -1;
        }

        memset(resizedTopics + *capacity, 0, (size_t)(newCapacity - *capacity) * sizeof(KCTopicInfo));
        *topicsPtr = resizedTopics;
        *capacity = newCapacity;
        topics = resizedTopics;
    }

    topics[count].name = kc_duplicate_string(topicName);
    if (topics[count].name == NULL) {
        return -1;
    }
    topics[count].partitionCount = 1;
    return count + 1;
}

static KCConsumerMemberInfo *kc_find_member_for_assignment(
    KCConsumerGroupInfo *group,
    const char *topicName,
    int32_t partition
) {
    if (group == NULL || topicName == NULL) {
        return NULL;
    }

    for (int memberIndex = 0; memberIndex < group->memberCount; memberIndex++) {
        KCConsumerMemberInfo *member = &group->members[memberIndex];
        for (int assignmentIndex = 0; assignmentIndex < member->assignmentCount; assignmentIndex++) {
            KCTopicPartitionAssignment *assignment = &member->assignments[assignmentIndex];
            if (assignment->topic != NULL &&
                strcmp(assignment->topic, topicName) == 0 &&
                assignment->partition == partition) {
                return member;
            }
        }
    }

    return NULL;
}

KCKafkaClient *kc_kafka_client_create(
    const char *bootstrapServers,
    const char *clientID,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (bootstrapServers == NULL || strlen(bootstrapServers) == 0) {
        kc_write_error(errorBuffer, errorBufferSize, "bootstrap.servers is required");
        return NULL;
    }
    if (clientID == NULL || strlen(clientID) == 0) {
        kc_write_error(errorBuffer, errorBufferSize, "client.id is required");
        return NULL;
    }

    rd_kafka_conf_t *configuration = rd_kafka_conf_new();
    char configError[512] = {0};
    if (rd_kafka_conf_set(configuration, "bootstrap.servers", bootstrapServers, configError, sizeof(configError)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(configuration, "client.id", clientID, configError, sizeof(configError)) != RD_KAFKA_CONF_OK) {
        kc_write_error(errorBuffer, errorBufferSize, configError);
        rd_kafka_conf_destroy(configuration);
        return NULL;
    }

    rd_kafka_t *handle = rd_kafka_new(RD_KAFKA_PRODUCER, configuration, configError, sizeof(configError));
    if (handle == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, configError);
        rd_kafka_conf_destroy(configuration);
        return NULL;
    }

    KCKafkaClient *client = (KCKafkaClient *)calloc(1, sizeof(KCKafkaClient));
    if (client == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate Kafka client");
        rd_kafka_destroy(handle);
        return NULL;
    }

    client->handle = handle;
    client->bootstrapServers = kc_duplicate_string(bootstrapServers);
    client->clientID = kc_duplicate_string(clientID);
    if (client->bootstrapServers == NULL || client->clientID == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to copy Kafka client configuration");
        rd_kafka_destroy(handle);
        free(client->bootstrapServers);
        free(client->clientID);
        free(client);
        return NULL;
    }
    atomic_fetch_add_explicit(&kc_active_client_count, 1, memory_order_relaxed);
    return client;
}

void kc_kafka_client_destroy(KCKafkaClient *client) {
    if (client == NULL) {
        return;
    }

    if (client->handle != NULL) {
        rd_kafka_flush(client->handle, 1000);
        rd_kafka_destroy(client->handle);
    }
    free(client->bootstrapServers);
    free(client->clientID);
    free(client);
    atomic_fetch_sub_explicit(&kc_active_client_count, 1, memory_order_relaxed);
}

int32_t kc_kafka_client_active_count(void) {
    return atomic_load_explicit(&kc_active_client_count, memory_order_relaxed);
}

static void kc_message_snapshot_reset(KCMessageSnapshot *snapshot) {
    if (snapshot == NULL) {
        return;
    }

    snapshot->messages = NULL;
    snapshot->messageCount = 0;
}

static rd_kafka_t *kc_create_consumer_handle(
    const char *bootstrapServers,
    const char *clientID,
    char *errorBuffer,
    size_t errorBufferSize
) {
    rd_kafka_conf_t *configuration = rd_kafka_conf_new();
    char configError[512] = {0};
    char groupID[128] = {0};
    snprintf(groupID, sizeof(groupID), "kafka-controller-reader-%lld", (long long)time(NULL));

    if (rd_kafka_conf_set(configuration, "bootstrap.servers", bootstrapServers, configError, sizeof(configError)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(configuration, "client.id", clientID, configError, sizeof(configError)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(configuration, "group.id", groupID, configError, sizeof(configError)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(configuration, "enable.partition.eof", "true", configError, sizeof(configError)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(configuration, "enable.auto.commit", "false", configError, sizeof(configError)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(configuration, "auto.offset.reset", "earliest", configError, sizeof(configError)) != RD_KAFKA_CONF_OK) {
        kc_write_error(errorBuffer, errorBufferSize, configError);
        rd_kafka_conf_destroy(configuration);
        return NULL;
    }

    rd_kafka_t *consumer = rd_kafka_new(RD_KAFKA_CONSUMER, configuration, configError, sizeof(configError));
    if (consumer == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, configError);
        rd_kafka_conf_destroy(configuration);
        return NULL;
    }

    return consumer;
}

static rd_kafka_t *kc_create_offset_commit_consumer_handle(
    const char *bootstrapServers,
    const char *clientID,
    const char *groupID,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
) {
    rd_kafka_conf_t *configuration = rd_kafka_conf_new();
    char configError[512] = {0};
    char timeoutValue[32] = {0};
    snprintf(timeoutValue, sizeof(timeoutValue), "%d", timeoutMs);

    if (rd_kafka_conf_set(configuration, "bootstrap.servers", bootstrapServers, configError, sizeof(configError)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(configuration, "client.id", clientID, configError, sizeof(configError)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(configuration, "group.id", groupID, configError, sizeof(configError)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(configuration, "enable.auto.commit", "false", configError, sizeof(configError)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(configuration, "socket.timeout.ms", timeoutValue, configError, sizeof(configError)) != RD_KAFKA_CONF_OK) {
        kc_write_error(errorBuffer, errorBufferSize, configError);
        rd_kafka_conf_destroy(configuration);
        return NULL;
    }

    rd_kafka_t *consumer = rd_kafka_new(RD_KAFKA_CONSUMER, configuration, configError, sizeof(configError));
    if (consumer == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, configError);
        rd_kafka_conf_destroy(configuration);
        return NULL;
    }

    return consumer;
}

int kc_kafka_client_test_connection(KCKafkaClient *client, int timeoutMs, char *errorBuffer, size_t errorBufferSize) {
    if (client == NULL || client->handle == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client is not initialized");
        return -1;
    }

    const struct rd_kafka_metadata *metadata = NULL;
    rd_kafka_resp_err_t result = rd_kafka_metadata(client->handle, 1, NULL, &metadata, timeoutMs);
    if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_err2str(result));
        return -1;
    }

    rd_kafka_metadata_destroy(metadata);
    return 0;
}

int kc_kafka_client_fetch_metadata(
    KCKafkaClient *client,
    int timeoutMs,
    KCMetadataSnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (client == NULL || client->handle == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client is not initialized");
        return -1;
    }

    if (snapshot == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Metadata snapshot output is required");
        return -1;
    }

    snapshot->brokers = NULL;
    snapshot->brokerCount = 0;
    snapshot->topics = NULL;
    snapshot->topicCount = 0;

    const struct rd_kafka_metadata *metadata = NULL;
    rd_kafka_resp_err_t result = rd_kafka_metadata(client->handle, 1, NULL, &metadata, timeoutMs);
    if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_err2str(result));
        return -1;
    }

    if (metadata->broker_cnt > 0) {
        snapshot->brokers = (KCBrokerInfo *)calloc((size_t)metadata->broker_cnt, sizeof(KCBrokerInfo));
        if (snapshot->brokers == NULL) {
            rd_kafka_metadata_destroy(metadata);
            kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate broker metadata");
            return -1;
        }
    }

    for (int i = 0; i < metadata->broker_cnt; i++) {
        snapshot->brokers[i].identifier = metadata->brokers[i].id;
        snapshot->brokers[i].host = kc_duplicate_string(metadata->brokers[i].host);
        snapshot->brokers[i].port = metadata->brokers[i].port;
    }
    snapshot->brokerCount = metadata->broker_cnt;

    if (metadata->topic_cnt > 0) {
        snapshot->topics = (KCTopicInfo *)calloc((size_t)metadata->topic_cnt, sizeof(KCTopicInfo));
        if (snapshot->topics == NULL) {
            rd_kafka_metadata_destroy(metadata);
            kc_kafka_metadata_free(snapshot);
            kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate topic metadata");
            return -1;
        }
    }

    for (int i = 0; i < metadata->topic_cnt; i++) {
        snapshot->topics[i].name = kc_duplicate_string(metadata->topics[i].topic);
        snapshot->topics[i].partitionCount = metadata->topics[i].partition_cnt;

        if (metadata->topics[i].partition_cnt > 0) {
            snapshot->topics[i].partitions =
                (KCPartitionInfo *)calloc((size_t)metadata->topics[i].partition_cnt, sizeof(KCPartitionInfo));
            if (snapshot->topics[i].partitions == NULL) {
                rd_kafka_metadata_destroy(metadata);
                kc_kafka_metadata_free(snapshot);
                kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate partition metadata");
                return -1;
            }
        }

        for (int partitionIndex = 0; partitionIndex < metadata->topics[i].partition_cnt; partitionIndex++) {
            const struct rd_kafka_metadata_partition *partition =
                &metadata->topics[i].partitions[partitionIndex];
            KCPartitionInfo *partitionInfo = &snapshot->topics[i].partitions[partitionIndex];
            int64_t lowWatermark = -1;
            int64_t highWatermark = -1;

            partitionInfo->identifier = partition->id;
            partitionInfo->leaderBrokerID = partition->leader;
            partitionInfo->lowWatermark = -1;
            partitionInfo->highWatermark = -1;

            if (partition->replica_cnt > 0) {
                partitionInfo->replicaBrokerIDs =
                    (int32_t *)calloc((size_t)partition->replica_cnt, sizeof(int32_t));
                if (partitionInfo->replicaBrokerIDs == NULL) {
                    rd_kafka_metadata_destroy(metadata);
                    kc_kafka_metadata_free(snapshot);
                    kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate partition replica metadata");
                    return -1;
                }

                for (int replicaIndex = 0; replicaIndex < partition->replica_cnt; replicaIndex++) {
                    partitionInfo->replicaBrokerIDs[replicaIndex] = partition->replicas[replicaIndex];
                }
                partitionInfo->replicaBrokerIDCount = partition->replica_cnt;
            }

            if (partition->isr_cnt > 0) {
                partitionInfo->inSyncReplicaBrokerIDs =
                    (int32_t *)calloc((size_t)partition->isr_cnt, sizeof(int32_t));
                if (partitionInfo->inSyncReplicaBrokerIDs == NULL) {
                    rd_kafka_metadata_destroy(metadata);
                    kc_kafka_metadata_free(snapshot);
                    kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate partition ISR metadata");
                    return -1;
                }

                for (int isrIndex = 0; isrIndex < partition->isr_cnt; isrIndex++) {
                    partitionInfo->inSyncReplicaBrokerIDs[isrIndex] = partition->isrs[isrIndex];
                }
                partitionInfo->inSyncReplicaBrokerIDCount = partition->isr_cnt;
            }

            if (rd_kafka_query_watermark_offsets(
                    client->handle,
                    metadata->topics[i].topic,
                    partition->id,
                    &lowWatermark,
                    &highWatermark,
                    timeoutMs
                ) == RD_KAFKA_RESP_ERR_NO_ERROR) {
                partitionInfo->lowWatermark = lowWatermark;
                partitionInfo->highWatermark = highWatermark;
            }
        }
    }
    snapshot->topicCount = metadata->topic_cnt;

    rd_kafka_metadata_destroy(metadata);
    return 0;
}

void kc_kafka_metadata_free(KCMetadataSnapshot *snapshot) {
    if (snapshot == NULL) {
        return;
    }

    if (snapshot->brokers != NULL) {
        for (int i = 0; i < snapshot->brokerCount; i++) {
            free((void *)snapshot->brokers[i].host);
        }
        free(snapshot->brokers);
    }

    if (snapshot->topics != NULL) {
        for (int i = 0; i < snapshot->topicCount; i++) {
            free((void *)snapshot->topics[i].name);

            if (snapshot->topics[i].partitions != NULL) {
                for (int partitionIndex = 0; partitionIndex < snapshot->topics[i].partitionCount; partitionIndex++) {
                    free(snapshot->topics[i].partitions[partitionIndex].replicaBrokerIDs);
                    free(snapshot->topics[i].partitions[partitionIndex].inSyncReplicaBrokerIDs);
                }
                free(snapshot->topics[i].partitions);
            }
        }
        free(snapshot->topics);
    }

    snapshot->brokers = NULL;
    snapshot->brokerCount = 0;
    snapshot->topics = NULL;
    snapshot->topicCount = 0;
}

void kc_kafka_metadata_summary_free(KCMetadataSummarySnapshot *snapshot) {
    if (snapshot == NULL) {
        return;
    }
    for (int i = 0; i < snapshot->brokerCount; i++) {
        free((void *)snapshot->brokers[i].host);
    }
    for (int i = 0; i < snapshot->topicCount; i++) {
        free((void *)snapshot->topics[i].name);
    }
    free(snapshot->brokers);
    free(snapshot->topics);
    snapshot->brokers = NULL;
    snapshot->brokerCount = 0;
    snapshot->topics = NULL;
    snapshot->topicCount = 0;
}

/*
 * 列表阶段只复制 Broker 与 Topic 摘要，绝不查询分区水位。
 * 该接口的网络开销固定为一次 Metadata 请求。
 */
int kc_kafka_client_fetch_metadata_summary(
    KCKafkaClient *client,
    int timeoutMs,
    KCMetadataSummarySnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (client == NULL || client->handle == NULL || snapshot == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client or metadata summary output is invalid");
        return -1;
    }
    snapshot->brokers = NULL;
    snapshot->brokerCount = 0;
    snapshot->topics = NULL;
    snapshot->topicCount = 0;

    const struct rd_kafka_metadata *metadata = NULL;
    rd_kafka_resp_err_t result = rd_kafka_metadata(client->handle, 1, NULL, &metadata, timeoutMs);
    if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_err2str(result));
        return -1;
    }

    if (metadata->broker_cnt > 0) {
        snapshot->brokers = calloc((size_t)metadata->broker_cnt, sizeof(KCBrokerInfo));
    }
    if (metadata->topic_cnt > 0) {
        snapshot->topics = calloc((size_t)metadata->topic_cnt, sizeof(KCTopicSummaryInfo));
    }
    if ((metadata->broker_cnt > 0 && snapshot->brokers == NULL) ||
        (metadata->topic_cnt > 0 && snapshot->topics == NULL)) {
        rd_kafka_metadata_destroy(metadata);
        kc_kafka_metadata_summary_free(snapshot);
        kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate metadata summary");
        return -1;
    }

    for (int i = 0; i < metadata->broker_cnt; i++) {
        snapshot->brokers[i].identifier = metadata->brokers[i].id;
        snapshot->brokers[i].host = kc_duplicate_string(metadata->brokers[i].host);
        snapshot->brokers[i].port = metadata->brokers[i].port;
        if (snapshot->brokers[i].host == NULL) {
            rd_kafka_metadata_destroy(metadata);
            snapshot->brokerCount = i + 1;
            kc_kafka_metadata_summary_free(snapshot);
            kc_write_error(errorBuffer, errorBufferSize, "Failed to copy broker metadata summary");
            return -1;
        }
    }
    snapshot->brokerCount = metadata->broker_cnt;
    int validTopicCount = 0;
    for (int i = 0; i < metadata->topic_cnt; i++) {
        const struct rd_kafka_metadata_topic *sourceTopic = &metadata->topics[i];
        if (sourceTopic->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
            continue;
        }

        KCTopicSummaryInfo *targetTopic = &snapshot->topics[validTopicCount];
        targetTopic->name = kc_duplicate_string(sourceTopic->topic);
        targetTopic->partitionCount = sourceTopic->partition_cnt;
        if (targetTopic->name == NULL) {
            rd_kafka_metadata_destroy(metadata);
            snapshot->topicCount = validTopicCount + 1;
            kc_kafka_metadata_summary_free(snapshot);
            kc_write_error(errorBuffer, errorBufferSize, "Failed to copy topic metadata summary");
            return -1;
        }
        validTopicCount += 1;
    }
    snapshot->topicCount = validTopicCount;
    rd_kafka_metadata_destroy(metadata);
    return 0;
}

void kc_kafka_broker_config_snapshot_free(KCBrokerConfigSnapshot *snapshot) {
    if (snapshot == NULL) {
        return;
    }

    for (int32_t index = 0; index < snapshot->entryCount; index++) {
        free((void *)snapshot->entries[index].name);
        free((void *)snapshot->entries[index].value);
    }
    free(snapshot->entries);
    memset(snapshot, 0, sizeof(*snapshot));
}

/*
 * DescribeConfigs 的 BROKER 资源一次只能描述一个 Broker，调用方据此自行控制逐个或并发加载。
 * 返回指针均依附于 Admin event，因此必须在销毁 event 前复制；敏感项即使异常返回了值也绝不复制。
 */
int kc_kafka_client_describe_broker_configs(
    KCKafkaClient *client,
    int32_t brokerID,
    int timeoutMs,
    KCBrokerConfigSnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (client == NULL || client->handle == NULL || snapshot == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client or broker config output is invalid");
        return -1;
    }
    if (brokerID < 0) {
        kc_write_error(errorBuffer, errorBufferSize, "Broker ID must not be negative");
        return -1;
    }
    if (timeoutMs <= 0) {
        kc_write_error(errorBuffer, errorBufferSize, "Broker config timeout must be greater than zero");
        return -1;
    }

    memset(snapshot, 0, sizeof(*snapshot));
    snapshot->brokerID = brokerID;

    int status = -1;
    char brokerIDText[32] = {0};
    char adminError[512] = {0};
    rd_kafka_ConfigResource_t *resource = NULL;
    rd_kafka_AdminOptions_t *options = NULL;
    rd_kafka_queue_t *queue = NULL;
    rd_kafka_event_t *event = NULL;

    int brokerIDLength = snprintf(brokerIDText, sizeof(brokerIDText), "%" PRId32, brokerID);
    if (brokerIDLength <= 0 || (size_t)brokerIDLength >= sizeof(brokerIDText)) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to format broker ID");
        goto cleanup;
    }

    resource = rd_kafka_ConfigResource_new(RD_KAFKA_RESOURCE_BROKER, brokerIDText);
    options = rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_DESCRIBECONFIGS);
    queue = rd_kafka_queue_new(client->handle);
    if (resource == NULL || options == NULL || queue == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to create broker config request");
        goto cleanup;
    }

    if (rd_kafka_AdminOptions_set_request_timeout(
            options,
            timeoutMs,
            adminError,
            sizeof(adminError)
        ) != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, adminError);
        goto cleanup;
    }

    /* 空配置项集合会被编码为 NULL，表示读取该 Broker 暴露的全部配置属性。 */
    rd_kafka_DescribeConfigs(client->handle, &resource, 1, options, queue);
    rd_kafka_ConfigResource_destroy(resource);
    resource = NULL;
    rd_kafka_AdminOptions_destroy(options);
    options = NULL;

    int pollTimeoutMs = timeoutMs <= INT_MAX - 1000 ? timeoutMs + 1000 : INT_MAX;
    event = kc_wait_for_admin_result(queue, pollTimeoutMs, errorBuffer, errorBufferSize);
    if (event == NULL) {
        goto cleanup;
    }

    const rd_kafka_DescribeConfigs_result_t *result =
        rd_kafka_event_DescribeConfigs_result(event);
    if (result == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Unexpected broker config result");
        goto cleanup;
    }

    size_t resourceCount = 0;
    const rd_kafka_ConfigResource_t **resources =
        rd_kafka_DescribeConfigs_result_resources(result, &resourceCount);
    if (resources == NULL || resourceCount != 1 || resources[0] == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Broker config result does not contain exactly one resource");
        goto cleanup;
    }

    const rd_kafka_ConfigResource_t *resultResource = resources[0];
    const char *resultResourceName = rd_kafka_ConfigResource_name(resultResource);
    if (rd_kafka_ConfigResource_type(resultResource) != RD_KAFKA_RESOURCE_BROKER ||
        resultResourceName == NULL || strcmp(resultResourceName, brokerIDText) != 0) {
        kc_write_error(errorBuffer, errorBufferSize, "Broker config result resource does not match the request");
        goto cleanup;
    }

    rd_kafka_resp_err_t resourceError = rd_kafka_ConfigResource_error(resultResource);
    if (resourceError != RD_KAFKA_RESP_ERR_NO_ERROR) {
        const char *resourceErrorMessage = rd_kafka_ConfigResource_error_string(resultResource);
        kc_write_error(
            errorBuffer,
            errorBufferSize,
            resourceErrorMessage != NULL ? resourceErrorMessage : rd_kafka_err2str(resourceError)
        );
        goto cleanup;
    }

    size_t entryCount = 0;
    const rd_kafka_ConfigEntry_t **entries =
        rd_kafka_ConfigResource_configs(resultResource, &entryCount);
    if (entryCount > (size_t)INT32_MAX) {
        kc_write_error(errorBuffer, errorBufferSize, "Broker config result contains too many entries");
        goto cleanup;
    }
    if (entryCount > 0 && entries == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Broker config entries are missing");
        goto cleanup;
    }

    if (entryCount > 0) {
        snapshot->entries = calloc(entryCount, sizeof(KCBrokerConfigEntryInfo));
        if (snapshot->entries == NULL) {
            kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate broker config snapshot");
            goto cleanup;
        }
    }
    snapshot->entryCount = (int32_t)entryCount;

    for (size_t index = 0; index < entryCount; index++) {
        const rd_kafka_ConfigEntry_t *sourceEntry = entries[index];
        if (sourceEntry == NULL || rd_kafka_ConfigEntry_name(sourceEntry) == NULL) {
            kc_write_error(errorBuffer, errorBufferSize, "Broker config result contains an invalid entry");
            goto cleanup;
        }

        KCBrokerConfigEntryInfo *targetEntry = &snapshot->entries[index];
        targetEntry->isReadOnly = rd_kafka_ConfigEntry_is_read_only(sourceEntry) > 0 ? 1 : 0;
        targetEntry->isDefault = rd_kafka_ConfigEntry_is_default(sourceEntry) > 0 ? 1 : 0;
        targetEntry->isSensitive = rd_kafka_ConfigEntry_is_sensitive(sourceEntry) > 0 ? 1 : 0;
        targetEntry->source = (int32_t)rd_kafka_ConfigEntry_source(sourceEntry);
        targetEntry->name = kc_duplicate_string(rd_kafka_ConfigEntry_name(sourceEntry));
        if (targetEntry->name == NULL) {
            kc_write_error(errorBuffer, errorBufferSize, "Failed to copy broker config name");
            goto cleanup;
        }

        if (targetEntry->isSensitive == 0) {
            const char *value = rd_kafka_ConfigEntry_value(sourceEntry);
            if (value != NULL) {
                targetEntry->value = kc_duplicate_string(value);
                if (targetEntry->value == NULL) {
                    kc_write_error(errorBuffer, errorBufferSize, "Failed to copy broker config value");
                    goto cleanup;
                }
            }
        }
    }

    status = 0;

cleanup:
    if (event != NULL) rd_kafka_event_destroy(event);
    if (resource != NULL) rd_kafka_ConfigResource_destroy(resource);
    if (options != NULL) rd_kafka_AdminOptions_destroy(options);
    if (queue != NULL) rd_kafka_queue_destroy(queue);
    if (status != 0) kc_kafka_broker_config_snapshot_free(snapshot);
    return status;
}

static KCPartitionInfo *kc_find_partition_info(KCTopicInfo *topic, int32_t partitionID) {
    for (int i = 0; topic != NULL && i < topic->partitionCount; i++) {
        if (topic->partitions[i].identifier == partitionID) {
            return &topic->partitions[i];
        }
    }
    return NULL;
}

/* 批量查询同一 Topic 的 Offset；单个分区失败时保留 -1，不丢弃其他成功结果。 */
static int kc_fill_topic_offsets(
    KCKafkaClient *client,
    KCTopicInfo *topic,
    rd_kafka_OffsetSpec_t specification,
    bool fillLowWatermark,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (topic->partitionCount == 0) {
        return 0;
    }
    rd_kafka_topic_partition_list_t *request = rd_kafka_topic_partition_list_new(topic->partitionCount);
    rd_kafka_queue_t *queue = rd_kafka_queue_new(client->handle);
    rd_kafka_AdminOptions_t *options =
        rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_LISTOFFSETS);
    char adminError[512] = {0};
    if (request == NULL || queue == NULL || options == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to create batched offset request");
        if (request != NULL) rd_kafka_topic_partition_list_destroy(request);
        if (queue != NULL) rd_kafka_queue_destroy(queue);
        if (options != NULL) rd_kafka_AdminOptions_destroy(options);
        return -1;
    }
    for (int i = 0; i < topic->partitionCount; i++) {
        rd_kafka_topic_partition_t *partition = rd_kafka_topic_partition_list_add(
            request,
            topic->name,
            topic->partitions[i].identifier
        );
        partition->offset = specification;
    }
    if (rd_kafka_AdminOptions_set_request_timeout(options, timeoutMs, adminError, sizeof(adminError)) !=
        RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, adminError);
        rd_kafka_topic_partition_list_destroy(request);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    rd_kafka_ListOffsets(client->handle, request, options, queue);
    rd_kafka_event_t *event = kc_wait_for_admin_result(queue, timeoutMs, errorBuffer, errorBufferSize);
    rd_kafka_topic_partition_list_destroy(request);
    rd_kafka_AdminOptions_destroy(options);
    if (event == NULL) {
        rd_kafka_queue_destroy(queue);
        return -1;
    }
    const rd_kafka_ListOffsets_result_t *result = rd_kafka_event_ListOffsets_result(event);
    if (result == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Unexpected batched topic offset result");
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }
    size_t resultCount = 0;
    const rd_kafka_ListOffsetsResultInfo_t **infos =
        rd_kafka_ListOffsets_result_infos(result, &resultCount);
    for (size_t i = 0; i < resultCount; i++) {
        const rd_kafka_topic_partition_t *partition =
            rd_kafka_ListOffsetsResultInfo_topic_partition(infos[i]);
        if (partition == NULL || partition->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
            continue;
        }
        KCPartitionInfo *partitionInfo = kc_find_partition_info(topic, partition->partition);
        if (partitionInfo != NULL) {
            if (fillLowWatermark) {
                partitionInfo->lowWatermark = partition->offset;
            } else {
                partitionInfo->highWatermark = partition->offset;
            }
        }
    }
    rd_kafka_event_destroy(event);
    rd_kafka_queue_destroy(queue);
    return 0;
}

void kc_kafka_topic_detail_free(KCTopicDetailSnapshot *snapshot) {
    if (snapshot == NULL) {
        return;
    }
    free((void *)snapshot->topic.name);
    for (int i = 0; i < snapshot->topic.partitionCount; i++) {
        free(snapshot->topic.partitions[i].replicaBrokerIDs);
        free(snapshot->topic.partitions[i].inSyncReplicaBrokerIDs);
    }
    free(snapshot->topic.partitions);
    memset(&snapshot->topic, 0, sizeof(snapshot->topic));
    snapshot->hasTopic = 0;
}

int kc_kafka_client_fetch_topic_detail(
    KCKafkaClient *client,
    const char *topicName,
    int timeoutMs,
    KCTopicDetailSnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (client == NULL || client->handle == NULL || topicName == NULL || topicName[0] == '\0' || snapshot == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client, topic name or topic detail output is invalid");
        return -1;
    }
    memset(snapshot, 0, sizeof(*snapshot));
    rd_kafka_topic_t *topicHandle = rd_kafka_topic_new(client->handle, topicName, NULL);
    if (topicHandle == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_err2str(rd_kafka_last_error()));
        return -1;
    }
    const struct rd_kafka_metadata *metadata = NULL;
    rd_kafka_resp_err_t metadataError =
        rd_kafka_metadata(client->handle, 0, topicHandle, &metadata, timeoutMs);
    rd_kafka_topic_destroy(topicHandle);
    if (metadataError != RD_KAFKA_RESP_ERR_NO_ERROR || metadata == NULL || metadata->topic_cnt == 0) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_err2str(metadataError));
        if (metadata != NULL) rd_kafka_metadata_destroy(metadata);
        return -1;
    }
    const struct rd_kafka_metadata_topic *source = &metadata->topics[0];
    if (source->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_err2str(source->err));
        rd_kafka_metadata_destroy(metadata);
        return -1;
    }

    KCTopicInfo *target = &snapshot->topic;
    target->name = kc_duplicate_string(source->topic);
    target->partitionCount = source->partition_cnt;
    if (source->partition_cnt > 0) {
        target->partitions = calloc((size_t)source->partition_cnt, sizeof(KCPartitionInfo));
    }
    if (target->name == NULL || (source->partition_cnt > 0 && target->partitions == NULL)) {
        rd_kafka_metadata_destroy(metadata);
        kc_kafka_topic_detail_free(snapshot);
        kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate topic detail");
        return -1;
    }
    for (int i = 0; i < source->partition_cnt; i++) {
        const struct rd_kafka_metadata_partition *partition = &source->partitions[i];
        KCPartitionInfo *targetPartition = &target->partitions[i];
        targetPartition->identifier = partition->id;
        targetPartition->leaderBrokerID = partition->leader;
        targetPartition->lowWatermark = -1;
        targetPartition->highWatermark = -1;
        targetPartition->replicaBrokerIDCount = partition->replica_cnt;
        targetPartition->inSyncReplicaBrokerIDCount = partition->isr_cnt;
        if (partition->replica_cnt > 0) {
            targetPartition->replicaBrokerIDs = calloc((size_t)partition->replica_cnt, sizeof(int32_t));
            if (targetPartition->replicaBrokerIDs == NULL) goto allocation_failed;
            memcpy(targetPartition->replicaBrokerIDs, partition->replicas, (size_t)partition->replica_cnt * sizeof(int32_t));
        }
        if (partition->isr_cnt > 0) {
            targetPartition->inSyncReplicaBrokerIDs = calloc((size_t)partition->isr_cnt, sizeof(int32_t));
            if (targetPartition->inSyncReplicaBrokerIDs == NULL) goto allocation_failed;
            memcpy(targetPartition->inSyncReplicaBrokerIDs, partition->isrs, (size_t)partition->isr_cnt * sizeof(int32_t));
        }
    }
    rd_kafka_metadata_destroy(metadata);
    snapshot->hasTopic = 1;
    /* 两个批量请求分别获取 earliest/latest；请求级失败才终止详情加载。 */
    if (kc_fill_topic_offsets(client, target, RD_KAFKA_OFFSET_SPEC_EARLIEST, true, timeoutMs, errorBuffer, errorBufferSize) != 0 ||
        kc_fill_topic_offsets(client, target, RD_KAFKA_OFFSET_SPEC_LATEST, false, timeoutMs, errorBuffer, errorBufferSize) != 0) {
        kc_kafka_topic_detail_free(snapshot);
        return -1;
    }
    return 0;

allocation_failed:
    rd_kafka_metadata_destroy(metadata);
    kc_kafka_topic_detail_free(snapshot);
    kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate topic partition detail");
    return -1;
}

void kc_kafka_consumer_groups_free(KCConsumerGroupSnapshot *snapshot) {
    if (snapshot == NULL || snapshot->groups == NULL) {
        return;
    }

    for (int i = 0; i < snapshot->groupCount; i++) {
        KCConsumerGroupInfo *group = &snapshot->groups[i];
        free((void *)group->groupID);
        free((void *)group->state);
        free((void *)group->type);
        free((void *)group->partitionAssignor);

        if (group->topics != NULL) {
            for (int topicIndex = 0; topicIndex < group->topicCount; topicIndex++) {
                free((void *)group->topics[topicIndex].name);
            }
            free(group->topics);
        }

        if (group->members != NULL) {
            for (int memberIndex = 0; memberIndex < group->memberCount; memberIndex++) {
                KCConsumerMemberInfo *member = &group->members[memberIndex];
                free((void *)member->consumerID);
                free((void *)member->clientID);
                free((void *)member->groupInstanceID);
                free((void *)member->host);

                if (member->assignments != NULL) {
                    for (int assignmentIndex = 0; assignmentIndex < member->assignmentCount; assignmentIndex++) {
                        free((void *)member->assignments[assignmentIndex].topic);
                    }
                    free(member->assignments);
                }
            }
            free(group->members);
        }

        if (group->partitionStatuses != NULL) {
            for (int statusIndex = 0; statusIndex < group->partitionStatusCount; statusIndex++) {
                free((void *)group->partitionStatuses[statusIndex].topic);
                free((void *)group->partitionStatuses[statusIndex].consumerID);
                free((void *)group->partitionStatuses[statusIndex].clientID);
                free((void *)group->partitionStatuses[statusIndex].host);
            }
            free(group->partitionStatuses);
        }
    }

    free(snapshot->groups);
    kc_consumer_group_snapshot_reset(snapshot);
}

void kc_kafka_consumer_group_summaries_free(KCConsumerGroupSummarySnapshot *snapshot) {
    if (snapshot == NULL) {
        return;
    }
    for (int i = 0; i < snapshot->groupCount; i++) {
        free((void *)snapshot->groups[i].groupID);
        free((void *)snapshot->groups[i].state);
        free((void *)snapshot->groups[i].type);
    }
    free(snapshot->groups);
    snapshot->groups = NULL;
    snapshot->groupCount = 0;
}

/* Group 列表只调用 ListConsumerGroups，不描述成员、不读取提交位点。 */
int kc_kafka_client_fetch_consumer_group_summaries(
    KCKafkaClient *client,
    int timeoutMs,
    KCConsumerGroupSummarySnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (client == NULL || client->handle == NULL || snapshot == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client or consumer group summary output is invalid");
        return -1;
    }
    snapshot->groups = NULL;
    snapshot->groupCount = 0;
    rd_kafka_queue_t *queue = rd_kafka_queue_new(client->handle);
    rd_kafka_AdminOptions_t *options =
        rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPS);
    char adminError[512] = {0};
    if (queue == NULL || options == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to create consumer group list request");
        if (queue != NULL) rd_kafka_queue_destroy(queue);
        if (options != NULL) rd_kafka_AdminOptions_destroy(options);
        return -1;
    }
    if (rd_kafka_AdminOptions_set_request_timeout(options, timeoutMs, adminError, sizeof(adminError)) !=
        RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, adminError);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return -1;
    }
    rd_kafka_ListConsumerGroups(client->handle, options, queue);
    rd_kafka_event_t *event = kc_wait_for_admin_result(queue, timeoutMs, errorBuffer, errorBufferSize);
    rd_kafka_AdminOptions_destroy(options);
    if (event == NULL) {
        rd_kafka_queue_destroy(queue);
        return -1;
    }
    const rd_kafka_ListConsumerGroups_result_t *result = rd_kafka_event_ListConsumerGroups_result(event);
    if (result == NULL) {
        kc_write_error(
            errorBuffer,
            errorBufferSize,
            "Unexpected consumer group list result"
        );
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }
    size_t groupCount = 0;
    const rd_kafka_ConsumerGroupListing_t **groups =
        rd_kafka_ListConsumerGroups_result_valid(result, &groupCount);
    size_t errorCount = 0;
    const rd_kafka_error_t **errors = rd_kafka_ListConsumerGroups_result_errors(result, &errorCount);
    if (groupCount == 0 && errorCount > 0 && errors != NULL && errors[0] != NULL) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_error_string(errors[0]));
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }
    if (groupCount > 0) {
        snapshot->groups = calloc(groupCount, sizeof(KCConsumerGroupSummaryInfo));
        if (snapshot->groups == NULL) {
            kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate consumer group summaries");
            rd_kafka_event_destroy(event);
            rd_kafka_queue_destroy(queue);
            return -1;
        }
    }
    for (size_t i = 0; i < groupCount; i++) {
        snapshot->groups[i].groupID =
            kc_duplicate_string(rd_kafka_ConsumerGroupListing_group_id(groups[i]));
        snapshot->groups[i].state = kc_duplicate_string(
            rd_kafka_consumer_group_state_name(rd_kafka_ConsumerGroupListing_state(groups[i]))
        );
        snapshot->groups[i].type = kc_duplicate_string(
            rd_kafka_consumer_group_type_name(rd_kafka_ConsumerGroupListing_type(groups[i]))
        );
        if (snapshot->groups[i].groupID == NULL ||
            snapshot->groups[i].state == NULL ||
            snapshot->groups[i].type == NULL) {
            snapshot->groupCount = (int32_t)i + 1;
            kc_kafka_consumer_group_summaries_free(snapshot);
            kc_write_error(errorBuffer, errorBufferSize, "Failed to copy consumer group summary");
            rd_kafka_event_destroy(event);
            rd_kafka_queue_destroy(queue);
            return -1;
        }
    }
    snapshot->groupCount = (int32_t)groupCount;
    rd_kafka_event_destroy(event);
    rd_kafka_queue_destroy(queue);
    return 0;
}

/*
 * DescribeConsumerGroups 在旧 Broker 上仍能返回消费者组状态。
 * description 的生命周期依赖 event，调用方完成字段复制前必须保留 event 和 queue。
 */
static int kc_request_consumer_group_description(
    KCKafkaClient *client,
    const char *groupID,
    int timeoutMs,
    rd_kafka_queue_t **queueOutput,
    rd_kafka_event_t **eventOutput,
    const rd_kafka_ConsumerGroupDescription_t **descriptionOutput,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (client == NULL || client->handle == NULL || groupID == NULL || groupID[0] == '\0' ||
        queueOutput == NULL || eventOutput == NULL || descriptionOutput == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client, consumer group ID or description output is invalid");
        return -1;
    }

    *queueOutput = NULL;
    *eventOutput = NULL;
    *descriptionOutput = NULL;

    rd_kafka_queue_t *queue = rd_kafka_queue_new(client->handle);
    rd_kafka_AdminOptions_t *options =
        rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_DESCRIBECONSUMERGROUPS);
    char adminError[512] = {0};
    if (queue == NULL || options == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to create consumer group description request");
        if (queue != NULL) rd_kafka_queue_destroy(queue);
        if (options != NULL) rd_kafka_AdminOptions_destroy(options);
        return -1;
    }

    if (rd_kafka_AdminOptions_set_request_timeout(options, timeoutMs, adminError, sizeof(adminError)) !=
        RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, adminError);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    const char *groupIDs[] = {groupID};
    rd_kafka_DescribeConsumerGroups(client->handle, groupIDs, 1, options, queue);
    rd_kafka_event_t *event =
        kc_wait_for_admin_result(queue, timeoutMs, errorBuffer, errorBufferSize);
    rd_kafka_AdminOptions_destroy(options);
    if (event == NULL) {
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    const rd_kafka_DescribeConsumerGroups_result_t *result =
        rd_kafka_event_DescribeConsumerGroups_result(event);
    size_t descriptionCount = 0;
    const rd_kafka_ConsumerGroupDescription_t **descriptions = result != NULL
        ? rd_kafka_DescribeConsumerGroups_result_groups(result, &descriptionCount)
        : NULL;
    if (descriptionCount != 1 || descriptions == NULL || descriptions[0] == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Consumer group description is empty");
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    const rd_kafka_error_t *descriptionError =
        rd_kafka_ConsumerGroupDescription_error(descriptions[0]);
    if (descriptionError != NULL) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_error_string(descriptionError));
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    *queueOutput = queue;
    *eventOutput = event;
    *descriptionOutput = descriptions[0];
    return 0;
}

/* 单组后台补全只执行 Describe，不读取成员分配、提交位点或分区水位。 */
int kc_kafka_client_describe_consumer_group_summary(
    KCKafkaClient *client,
    const char *groupID,
    int timeoutMs,
    KCConsumerGroupSummarySnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (snapshot == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Consumer group summary output is required");
        return -1;
    }
    snapshot->groups = NULL;
    snapshot->groupCount = 0;

    rd_kafka_queue_t *queue = NULL;
    rd_kafka_event_t *event = NULL;
    const rd_kafka_ConsumerGroupDescription_t *description = NULL;
    if (kc_request_consumer_group_description(
            client,
            groupID,
            timeoutMs,
            &queue,
            &event,
            &description,
            errorBuffer,
            errorBufferSize
        ) != 0) {
        return -1;
    }

    snapshot->groups = calloc(1, sizeof(KCConsumerGroupSummaryInfo));
    if (snapshot->groups == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate described consumer group summary");
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }
    snapshot->groupCount = 1;

    rd_kafka_consumer_group_type_t groupType =
        rd_kafka_ConsumerGroupDescription_type(description);
    if (groupType == RD_KAFKA_CONSUMER_GROUP_TYPE_UNKNOWN) {
        /* KIP-848 之前只有经典消费者组，旧版 Describe 响应没有 GroupType 字段。 */
        groupType = RD_KAFKA_CONSUMER_GROUP_TYPE_CLASSIC;
    }

    snapshot->groups[0].groupID =
        kc_duplicate_string(rd_kafka_ConsumerGroupDescription_group_id(description));
    snapshot->groups[0].state = kc_duplicate_string(
        rd_kafka_consumer_group_state_name(rd_kafka_ConsumerGroupDescription_state(description))
    );
    snapshot->groups[0].type =
        kc_duplicate_string(rd_kafka_consumer_group_type_name(groupType));
    if (snapshot->groups[0].groupID == NULL ||
        snapshot->groups[0].state == NULL ||
        snapshot->groups[0].type == NULL) {
        kc_kafka_consumer_group_summaries_free(snapshot);
        kc_write_error(errorBuffer, errorBufferSize, "Failed to copy described consumer group summary");
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    rd_kafka_event_destroy(event);
    rd_kafka_queue_destroy(queue);
    return 0;
}

static void kc_consumer_group_info_free(KCConsumerGroupInfo *group) {
    if (group == NULL) return;
    free((void *)group->groupID);
    free((void *)group->state);
    free((void *)group->type);
    free((void *)group->partitionAssignor);
    for (int i = 0; i < group->topicCount; i++) {
        free((void *)group->topics[i].name);
    }
    free(group->topics);
    for (int i = 0; i < group->memberCount; i++) {
        KCConsumerMemberInfo *member = &group->members[i];
        free((void *)member->consumerID);
        free((void *)member->clientID);
        free((void *)member->groupInstanceID);
        free((void *)member->host);
        for (int j = 0; j < member->assignmentCount; j++) {
            free((void *)member->assignments[j].topic);
        }
        free(member->assignments);
    }
    free(group->members);
    for (int i = 0; i < group->partitionStatusCount; i++) {
        free((void *)group->partitionStatuses[i].topic);
        free((void *)group->partitionStatuses[i].consumerID);
        free((void *)group->partitionStatuses[i].clientID);
        free((void *)group->partitionStatuses[i].host);
    }
    free(group->partitionStatuses);
    memset(group, 0, sizeof(*group));
}

void kc_kafka_consumer_group_detail_free(KCConsumerGroupDetailSnapshot *snapshot) {
    if (snapshot == NULL) return;
    kc_consumer_group_info_free(&snapshot->group);
    snapshot->hasGroup = 0;
}

static KCConsumerPartitionStatusInfo *kc_find_partition_status(
    KCConsumerGroupInfo *group,
    const char *topic,
    int32_t partition
) {
    for (int i = 0; group != NULL && i < group->partitionStatusCount; i++) {
        KCConsumerPartitionStatusInfo *status = &group->partitionStatuses[i];
        if (status->topic != NULL && strcmp(status->topic, topic) == 0 && status->partition == partition) {
            return status;
        }
    }
    return NULL;
}

/* 对组内全部已提交分区一次性查询 latest，分区级失败继续保留 -1。 */
static int kc_fill_consumer_group_latest_offsets(
    KCKafkaClient *client,
    KCConsumerGroupInfo *group,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (group->partitionStatusCount == 0) return 0;
    rd_kafka_topic_partition_list_t *request =
        rd_kafka_topic_partition_list_new(group->partitionStatusCount);
    rd_kafka_queue_t *queue = rd_kafka_queue_new(client->handle);
    rd_kafka_AdminOptions_t *options =
        rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_LISTOFFSETS);
    char adminError[512] = {0};
    if (request == NULL || queue == NULL || options == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to create consumer group latest offset request");
        if (request != NULL) rd_kafka_topic_partition_list_destroy(request);
        if (queue != NULL) rd_kafka_queue_destroy(queue);
        if (options != NULL) rd_kafka_AdminOptions_destroy(options);
        return -1;
    }
    for (int i = 0; i < group->partitionStatusCount; i++) {
        KCConsumerPartitionStatusInfo *status = &group->partitionStatuses[i];
        rd_kafka_topic_partition_t *partition =
            rd_kafka_topic_partition_list_add(request, status->topic, status->partition);
        partition->offset = RD_KAFKA_OFFSET_SPEC_LATEST;
    }
    if (rd_kafka_AdminOptions_set_request_timeout(options, timeoutMs, adminError, sizeof(adminError)) !=
        RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, adminError);
        rd_kafka_topic_partition_list_destroy(request);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return -1;
    }
    rd_kafka_ListOffsets(client->handle, request, options, queue);
    rd_kafka_event_t *event = kc_wait_for_admin_result(queue, timeoutMs, errorBuffer, errorBufferSize);
    rd_kafka_topic_partition_list_destroy(request);
    rd_kafka_AdminOptions_destroy(options);
    if (event == NULL) {
        rd_kafka_queue_destroy(queue);
        return -1;
    }
    const rd_kafka_ListOffsets_result_t *result = rd_kafka_event_ListOffsets_result(event);
    if (result == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Unexpected consumer group latest offset result");
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }
    size_t resultCount = 0;
    const rd_kafka_ListOffsetsResultInfo_t **infos =
        rd_kafka_ListOffsets_result_infos(result, &resultCount);
    for (size_t i = 0; i < resultCount; i++) {
        const rd_kafka_topic_partition_t *partition =
            rd_kafka_ListOffsetsResultInfo_topic_partition(infos[i]);
        if (partition == NULL || partition->err != RD_KAFKA_RESP_ERR_NO_ERROR) continue;
        KCConsumerPartitionStatusInfo *status =
            kc_find_partition_status(group, partition->topic, partition->partition);
        if (status != NULL) {
            status->highWatermark = partition->offset;
            if (status->committedOffset >= 0) {
                status->lag = partition->offset - status->committedOffset;
                if (status->lag < 0) status->lag = 0;
            }
        }
    }
    rd_kafka_event_destroy(event);
    rd_kafka_queue_destroy(queue);
    return 0;
}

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
) {
    if (client == NULL || client->handle == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client is not initialized");
        return -1;
    }

    if (snapshot == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Message snapshot output is required");
        return -1;
    }

    if (topicName == NULL || strlen(topicName) == 0) {
        kc_write_error(errorBuffer, errorBufferSize, "Topic name is required");
        return -1;
    }

    if (count <= 0) {
        kc_write_error(errorBuffer, errorBufferSize, "Message count must be greater than zero");
        return -1;
    }

    kc_message_snapshot_reset(snapshot);

    int64_t lowWatermark = -1;
    int64_t highWatermark = -1;
    rd_kafka_resp_err_t watermarkResult =
        rd_kafka_query_watermark_offsets(client->handle, topicName, partition, &lowWatermark, &highWatermark, timeoutMs);
    if (watermarkResult != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_err2str(watermarkResult));
        return -1;
    }

    int64_t startOffset = useLatest ? highWatermark - count : lowWatermark;
    if (startOffset < lowWatermark) {
        startOffset = lowWatermark;
    }

    rd_kafka_t *consumer = kc_create_consumer_handle(
        client->bootstrapServers,
        client->clientID,
        errorBuffer,
        errorBufferSize
    );
    if (consumer == NULL) {
        return -1;
    }

    rd_kafka_topic_partition_list_t *assignments = rd_kafka_topic_partition_list_new(1);
    rd_kafka_topic_partition_t *assignment = rd_kafka_topic_partition_list_add(assignments, topicName, partition);
    assignment->offset = startOffset;

    if (rd_kafka_assign(consumer, assignments) != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to assign partition for message browsing");
        rd_kafka_topic_partition_list_destroy(assignments);
        rd_kafka_destroy(consumer);
        return -1;
    }

    rd_kafka_topic_partition_list_destroy(assignments);

    snapshot->messages = (KCMessageRecord *)calloc((size_t)count, sizeof(KCMessageRecord));
    if (snapshot->messages == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate message snapshot");
        rd_kafka_assign(consumer, NULL);
        rd_kafka_destroy(consumer);
        return -1;
    }

    int attempts = 0;
    while (snapshot->messageCount < count && attempts < count + 8) {
        rd_kafka_message_t *message = rd_kafka_consumer_poll(consumer, timeoutMs);
        attempts += 1;

        if (message == NULL) {
            continue;
        }

        if (message->err == RD_KAFKA_RESP_ERR__PARTITION_EOF) {
            rd_kafka_message_destroy(message);
            break;
        }

        if (message->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
            kc_write_error(errorBuffer, errorBufferSize, rd_kafka_message_errstr(message));
            rd_kafka_message_destroy(message);
            kc_kafka_message_snapshot_free(snapshot);
            rd_kafka_assign(consumer, NULL);
            rd_kafka_destroy(consumer);
            return -1;
        }

        KCMessageRecord *record = &snapshot->messages[snapshot->messageCount];
        if (message->key != NULL && message->key_len > 0) {
            char *key = (char *)calloc((size_t)message->key_len + 1, sizeof(char));
            if (key != NULL) {
                memcpy(key, message->key, (size_t)message->key_len);
                record->key = key;
            }
        }

        if (message->payload != NULL && message->len > 0) {
            char *value = (char *)calloc((size_t)message->len + 1, sizeof(char));
            if (value != NULL) {
                memcpy(value, message->payload, (size_t)message->len);
                record->value = value;
            }
        }

        record->offset = message->offset;
        record->partition = message->partition;

        rd_kafka_timestamp_type_t timestampType = RD_KAFKA_TIMESTAMP_NOT_AVAILABLE;
        record->timestamp = rd_kafka_message_timestamp(message, &timestampType);
        if (timestampType == RD_KAFKA_TIMESTAMP_NOT_AVAILABLE) {
            record->timestamp = -1;
        }

        snapshot->messageCount += 1;
        rd_kafka_message_destroy(message);
    }

    rd_kafka_assign(consumer, NULL);
    rd_kafka_destroy(consumer);
    return 0;
}

int kc_kafka_client_produce_message(
    KCKafkaClient *client,
    const char *topicName,
    int32_t partition,
    const char *key,
    const char *value,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (client == NULL || client->handle == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client is not initialized");
        return -1;
    }

    if (topicName == NULL || strlen(topicName) == 0) {
        kc_write_error(errorBuffer, errorBufferSize, "Topic name is required");
        return -1;
    }

    if (value == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Message value is required");
        return -1;
    }

    size_t keyLength = key != NULL ? strlen(key) : 0;
    size_t valueLength = strlen(value);
    int32_t targetPartition = partition >= 0 ? partition : RD_KAFKA_PARTITION_UA;

    rd_kafka_resp_err_t result = rd_kafka_producev(
        client->handle,
        RD_KAFKA_V_TOPIC(topicName),
        RD_KAFKA_V_PARTITION(targetPartition),
        RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
        RD_KAFKA_V_VALUE((void *)value, valueLength),
        RD_KAFKA_V_KEY((void *)key, keyLength),
        RD_KAFKA_V_END
    );

    if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_err2str(result));
        return -1;
    }

    result = rd_kafka_flush(client->handle, timeoutMs);
    if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_err2str(result));
        return -1;
    }

    return 0;
}

int kc_kafka_client_create_topic(
    KCKafkaClient *client,
    const char *topicName,
    int32_t partitionCount,
    int16_t replicationFactor,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (client == NULL || client->handle == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client is not initialized");
        return -1;
    }

    if (topicName == NULL || strlen(topicName) == 0) {
        kc_write_error(errorBuffer, errorBufferSize, "Topic name is required");
        return -1;
    }

    if (partitionCount <= 0) {
        kc_write_error(errorBuffer, errorBufferSize, "Partition count must be greater than 0");
        return -1;
    }

    if (replicationFactor <= 0) {
        kc_write_error(errorBuffer, errorBufferSize, "Replication factor must be greater than 0");
        return -1;
    }

    rd_kafka_queue_t *queue = rd_kafka_queue_new(client->handle);
    rd_kafka_AdminOptions_t *options = rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_CREATETOPICS);
    rd_kafka_NewTopic_t *newTopic = rd_kafka_NewTopic_new(topicName, partitionCount, replicationFactor, NULL, 0);
    char adminError[512] = {0};

    if (queue == NULL || options == NULL || newTopic == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to create Kafka topic admin request");
        if (newTopic != NULL) {
            rd_kafka_NewTopic_destroy(newTopic);
        }
        if (options != NULL) {
            rd_kafka_AdminOptions_destroy(options);
        }
        if (queue != NULL) {
            rd_kafka_queue_destroy(queue);
        }
        return -1;
    }

    if (rd_kafka_AdminOptions_set_request_timeout(options, timeoutMs, adminError, sizeof(adminError)) !=
        RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, adminError);
        rd_kafka_NewTopic_destroy(newTopic);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    rd_kafka_NewTopic_t *topics[] = {newTopic};
    rd_kafka_CreateTopics(client->handle, topics, 1, options, queue);

    rd_kafka_event_t *event = kc_wait_for_admin_result(queue, timeoutMs, errorBuffer, errorBufferSize);
    rd_kafka_NewTopic_destroy(newTopic);
    rd_kafka_AdminOptions_destroy(options);

    if (event == NULL) {
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    const rd_kafka_CreateTopics_result_t *result = rd_kafka_event_CreateTopics_result(event);
    if (result == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Unexpected Kafka admin result for topic creation");
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    size_t topicResultCount = 0;
    const rd_kafka_topic_result_t **topicResults = rd_kafka_CreateTopics_result_topics(result, &topicResultCount);
    if (topicResultCount > 0 && topicResults[0] != NULL) {
        rd_kafka_resp_err_t topicError = rd_kafka_topic_result_error(topicResults[0]);
        if (topicError != RD_KAFKA_RESP_ERR_NO_ERROR) {
            kc_write_error(errorBuffer, errorBufferSize, rd_kafka_topic_result_error_string(topicResults[0]));
            rd_kafka_event_destroy(event);
            rd_kafka_queue_destroy(queue);
            return -1;
        }
    }

    rd_kafka_event_destroy(event);
    rd_kafka_queue_destroy(queue);
    return 0;
}

int kc_kafka_client_delete_topic(
    KCKafkaClient *client,
    const char *topicName,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (client == NULL || client->handle == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client is not initialized");
        return -1;
    }

    if (topicName == NULL || strlen(topicName) == 0) {
        kc_write_error(errorBuffer, errorBufferSize, "Topic name is required");
        return -1;
    }

    rd_kafka_queue_t *queue = rd_kafka_queue_new(client->handle);
    rd_kafka_AdminOptions_t *options = rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_DELETETOPICS);
    rd_kafka_DeleteTopic_t *deleteTopic = rd_kafka_DeleteTopic_new(topicName);
    char adminError[512] = {0};

    if (queue == NULL || options == NULL || deleteTopic == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to create Kafka topic deletion request");
        if (deleteTopic != NULL) {
            rd_kafka_DeleteTopic_destroy(deleteTopic);
        }
        if (options != NULL) {
            rd_kafka_AdminOptions_destroy(options);
        }
        if (queue != NULL) {
            rd_kafka_queue_destroy(queue);
        }
        return -1;
    }

    if (rd_kafka_AdminOptions_set_request_timeout(options, timeoutMs, adminError, sizeof(adminError)) !=
        RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, adminError);
        rd_kafka_DeleteTopic_destroy(deleteTopic);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    rd_kafka_DeleteTopic_t *topics[] = {deleteTopic};
    rd_kafka_DeleteTopics(client->handle, topics, 1, options, queue);

    rd_kafka_event_t *event = kc_wait_for_admin_result(queue, timeoutMs, errorBuffer, errorBufferSize);
    rd_kafka_DeleteTopic_destroy(deleteTopic);
    rd_kafka_AdminOptions_destroy(options);

    if (event == NULL) {
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    const rd_kafka_DeleteTopics_result_t *result = rd_kafka_event_DeleteTopics_result(event);
    if (result == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Unexpected Kafka admin result for topic deletion");
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    size_t topicResultCount = 0;
    const rd_kafka_topic_result_t **topicResults = rd_kafka_DeleteTopics_result_topics(result, &topicResultCount);
    if (topicResultCount > 0 && topicResults[0] != NULL) {
        rd_kafka_resp_err_t topicError = rd_kafka_topic_result_error(topicResults[0]);
        if (topicError != RD_KAFKA_RESP_ERR_NO_ERROR) {
            kc_write_error(errorBuffer, errorBufferSize, rd_kafka_topic_result_error_string(topicResults[0]));
            rd_kafka_event_destroy(event);
            rd_kafka_queue_destroy(queue);
            return -1;
        }
    }

    rd_kafka_event_destroy(event);
    rd_kafka_queue_destroy(queue);
    return 0;
}

static int kc_consumer_group_exists(
    KCKafkaClient *client,
    const char *groupID,
    int timeoutMs,
    bool *exists,
    char *errorBuffer,
    size_t errorBufferSize
) {
    *exists = false;

    rd_kafka_queue_t *queue = rd_kafka_queue_new(client->handle);
    rd_kafka_AdminOptions_t *options =
        rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPS);
    char adminError[512] = {0};

    if (queue == NULL || options == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to create consumer group lookup request");
        if (options != NULL) {
            rd_kafka_AdminOptions_destroy(options);
        }
        if (queue != NULL) {
            rd_kafka_queue_destroy(queue);
        }
        return -1;
    }

    if (rd_kafka_AdminOptions_set_request_timeout(options, timeoutMs, adminError, sizeof(adminError)) !=
        RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, adminError);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    rd_kafka_ListConsumerGroups(client->handle, options, queue);
    rd_kafka_event_t *event = kc_wait_for_admin_result(queue, timeoutMs, errorBuffer, errorBufferSize);
    if (event == NULL) {
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    const rd_kafka_ListConsumerGroups_result_t *result = rd_kafka_event_ListConsumerGroups_result(event);
    if (result == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Unexpected consumer group lookup result");
        rd_kafka_event_destroy(event);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    size_t errorCount = 0;
    const rd_kafka_error_t **errors = rd_kafka_ListConsumerGroups_result_errors(result, &errorCount);
    if (errorCount > 0 && errors != NULL && errors[0] != NULL) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_error_string(errors[0]));
        rd_kafka_event_destroy(event);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    size_t groupCount = 0;
    const rd_kafka_ConsumerGroupListing_t **groups =
        rd_kafka_ListConsumerGroups_result_valid(result, &groupCount);
    for (size_t index = 0; index < groupCount; index++) {
        const char *listedGroupID = rd_kafka_ConsumerGroupListing_group_id(groups[index]);
        if (listedGroupID != NULL && strcmp(listedGroupID, groupID) == 0) {
            *exists = true;
            break;
        }
    }

    rd_kafka_event_destroy(event);
    rd_kafka_AdminOptions_destroy(options);
    rd_kafka_queue_destroy(queue);
    return 0;
}

static const struct rd_kafka_metadata_topic *kc_find_metadata_topic(
    const struct rd_kafka_metadata *metadata,
    const char *topicName
) {
    if (metadata == NULL || topicName == NULL) {
        return NULL;
    }

    for (int index = 0; index < metadata->topic_cnt; index++) {
        if (metadata->topics[index].topic != NULL &&
            strcmp(metadata->topics[index].topic, topicName) == 0) {
            return &metadata->topics[index];
        }
    }

    return NULL;
}

static bool kc_topic_was_already_selected(
    const char *const *topicNames,
    int32_t currentIndex
) {
    for (int32_t index = 0; index < currentIndex; index++) {
        if (strcmp(topicNames[index], topicNames[currentIndex]) == 0) {
            return true;
        }
    }

    return false;
}

static rd_kafka_topic_partition_list_t *kc_prepare_consumer_group_offsets(
    KCKafkaClient *client,
    const char *const *topicNames,
    int32_t topicCount,
    KCConsumerGroupInitialOffset initialOffset,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
) {
    const struct rd_kafka_metadata *metadata = NULL;
    rd_kafka_resp_err_t metadataError =
        rd_kafka_metadata(client->handle, 1, NULL, &metadata, timeoutMs);
    if (metadataError != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_err2str(metadataError));
        return NULL;
    }

    int partitionCount = 0;
    for (int32_t topicIndex = 0; topicIndex < topicCount; topicIndex++) {
        if (kc_topic_was_already_selected(topicNames, topicIndex)) {
            continue;
        }

        const struct rd_kafka_metadata_topic *topic =
            kc_find_metadata_topic(metadata, topicNames[topicIndex]);
        if (topic == NULL) {
            char message[512] = {0};
            snprintf(message, sizeof(message), "Topic not found: %s", topicNames[topicIndex]);
            kc_write_error(errorBuffer, errorBufferSize, message);
            rd_kafka_metadata_destroy(metadata);
            return NULL;
        }

        if (topic->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
            char message[512] = {0};
            snprintf(
                message,
                sizeof(message),
                "Failed to load topic %s: %s",
                topicNames[topicIndex],
                rd_kafka_err2str(topic->err)
            );
            kc_write_error(errorBuffer, errorBufferSize, message);
            rd_kafka_metadata_destroy(metadata);
            return NULL;
        }

        partitionCount += topic->partition_cnt;
    }

    if (partitionCount <= 0) {
        kc_write_error(errorBuffer, errorBufferSize, "Selected topics do not contain any partitions");
        rd_kafka_metadata_destroy(metadata);
        return NULL;
    }

    rd_kafka_topic_partition_list_t *offsets = rd_kafka_topic_partition_list_new(partitionCount);
    if (offsets == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate consumer group offsets");
        rd_kafka_metadata_destroy(metadata);
        return NULL;
    }

    /* 创建前重新读取每个分区的水位，避免使用界面中可能已经过期的 Offset。 */
    for (int32_t topicIndex = 0; topicIndex < topicCount; topicIndex++) {
        if (kc_topic_was_already_selected(topicNames, topicIndex)) {
            continue;
        }

        const struct rd_kafka_metadata_topic *topic =
            kc_find_metadata_topic(metadata, topicNames[topicIndex]);
        for (int partitionIndex = 0; partitionIndex < topic->partition_cnt; partitionIndex++) {
            const struct rd_kafka_metadata_partition *partition = &topic->partitions[partitionIndex];
            int64_t lowWatermark = -1;
            int64_t highWatermark = -1;
            rd_kafka_resp_err_t watermarkError = rd_kafka_query_watermark_offsets(
                client->handle,
                topic->topic,
                partition->id,
                &lowWatermark,
                &highWatermark,
                timeoutMs
            );

            if (watermarkError != RD_KAFKA_RESP_ERR_NO_ERROR) {
                char message[512] = {0};
                snprintf(
                    message,
                    sizeof(message),
                    "Failed to load watermark for %s[%d]: %s",
                    topic->topic,
                    partition->id,
                    rd_kafka_err2str(watermarkError)
                );
                kc_write_error(errorBuffer, errorBufferSize, message);
                rd_kafka_topic_partition_list_destroy(offsets);
                rd_kafka_metadata_destroy(metadata);
                return NULL;
            }

            rd_kafka_topic_partition_t *offset =
                rd_kafka_topic_partition_list_add(offsets, topic->topic, partition->id);
            offset->offset = initialOffset == KCConsumerGroupInitialOffsetLatest
                ? highWatermark
                : lowWatermark;
        }
    }

    rd_kafka_metadata_destroy(metadata);
    return offsets;
}

/*
 * 返回 0 表示管理 API 创建成功，1 表示 Broker 不支持该 API，需要走兼容回退，
 * -1 表示真实失败。只有明确的版本不支持错误才允许回退，避免掩盖权限和网络问题。
 */
static int kc_try_alter_consumer_group_offsets(
    KCKafkaClient *client,
    const char *groupID,
    const rd_kafka_topic_partition_list_t *offsets,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
) {
    rd_kafka_queue_t *queue = rd_kafka_queue_new(client->handle);
    rd_kafka_AdminOptions_t *options =
        rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_ALTERCONSUMERGROUPOFFSETS);
    rd_kafka_AlterConsumerGroupOffsets_t *request =
        rd_kafka_AlterConsumerGroupOffsets_new(groupID, offsets);
    char adminError[512] = {0};

    if (queue == NULL || options == NULL || request == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to create consumer group offset request");
        if (request != NULL) {
            rd_kafka_AlterConsumerGroupOffsets_destroy(request);
        }
        if (options != NULL) {
            rd_kafka_AdminOptions_destroy(options);
        }
        if (queue != NULL) {
            rd_kafka_queue_destroy(queue);
        }
        return -1;
    }

    if (rd_kafka_AdminOptions_set_request_timeout(options, timeoutMs, adminError, sizeof(adminError)) !=
        RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, adminError);
        rd_kafka_AlterConsumerGroupOffsets_destroy(request);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    rd_kafka_AlterConsumerGroupOffsets_t *requests[] = {request};
    rd_kafka_AlterConsumerGroupOffsets(client->handle, requests, 1, options, queue);
    rd_kafka_event_t *event = rd_kafka_queue_poll(queue, timeoutMs);
    rd_kafka_AlterConsumerGroupOffsets_destroy(request);
    rd_kafka_AdminOptions_destroy(options);

    if (event == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka admin request timed out");
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    rd_kafka_resp_err_t eventError = rd_kafka_event_error(event);
    if (eventError == RD_KAFKA_RESP_ERR_UNSUPPORTED_VERSION) {
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return 1;
    }
    if (eventError != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_event_error_string(event));
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    const rd_kafka_AlterConsumerGroupOffsets_result_t *result =
        rd_kafka_event_AlterConsumerGroupOffsets_result(event);
    if (result == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Unexpected consumer group offset result");
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    size_t groupCount = 0;
    const rd_kafka_group_result_t **groups =
        rd_kafka_AlterConsumerGroupOffsets_result_groups(result, &groupCount);
    if (groupCount == 0 || groups == NULL || groups[0] == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Consumer group offset result is empty");
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    const rd_kafka_error_t *groupError = rd_kafka_group_result_error(groups[0]);
    if (groupError != NULL) {
        rd_kafka_resp_err_t errorCode = rd_kafka_error_code(groupError);
        if (errorCode == RD_KAFKA_RESP_ERR_UNSUPPORTED_VERSION) {
            rd_kafka_event_destroy(event);
            rd_kafka_queue_destroy(queue);
            return 1;
        }

        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_error_string(groupError));
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    const rd_kafka_topic_partition_list_t *partitionResults =
        rd_kafka_group_result_partitions(groups[0]);
    int unsupportedCount = 0;
    int partitionErrorCount = 0;
    const rd_kafka_topic_partition_t *firstFailedPartition = NULL;
    if (partitionResults != NULL) {
        for (int index = 0; index < partitionResults->cnt; index++) {
            const rd_kafka_topic_partition_t *partition = &partitionResults->elems[index];
            if (partition->err == RD_KAFKA_RESP_ERR_NO_ERROR) {
                continue;
            }

            partitionErrorCount += 1;
            if (firstFailedPartition == NULL) {
                firstFailedPartition = partition;
            }
            if (partition->err == RD_KAFKA_RESP_ERR_UNSUPPORTED_VERSION) {
                unsupportedCount += 1;
            }
        }
    }

    if (partitionErrorCount > 0 && partitionErrorCount == unsupportedCount &&
        partitionResults != NULL && partitionErrorCount == partitionResults->cnt) {
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return 1;
    }

    if (firstFailedPartition != NULL) {
        char message[512] = {0};
        snprintf(
            message,
            sizeof(message),
            "Failed to initialize offset for %s[%d]: %s",
            firstFailedPartition->topic,
            firstFailedPartition->partition,
            rd_kafka_err2str(firstFailedPartition->err)
        );
        kc_write_error(errorBuffer, errorBufferSize, message);
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    rd_kafka_event_destroy(event);
    rd_kafka_queue_destroy(queue);
    return 0;
}

static int kc_commit_consumer_group_offsets(
    KCKafkaClient *client,
    const char *groupID,
    const rd_kafka_topic_partition_list_t *offsets,
    int timeoutMs,
    char *errorBuffer,
    size_t errorBufferSize
) {
    rd_kafka_t *consumer = kc_create_offset_commit_consumer_handle(
        client->bootstrapServers,
        client->clientID,
        groupID,
        timeoutMs,
        errorBuffer,
        errorBufferSize
    );
    if (consumer == NULL) {
        return -1;
    }

    /* 兼容路径只提交明确 Offset，不订阅、不分配分区，也不会拉取任何消息。 */
    rd_kafka_resp_err_t result = rd_kafka_commit(consumer, offsets, 0);
    if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_err2str(result));
        rd_kafka_destroy(consumer);
        return -1;
    }

    rd_kafka_destroy(consumer);
    return 0;
}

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
) {
    if (client == NULL || client->handle == NULL || client->bootstrapServers == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client is not initialized");
        return -1;
    }

    if (groupID == NULL || strlen(groupID) == 0) {
        kc_write_error(errorBuffer, errorBufferSize, "Consumer group ID is required");
        return -1;
    }

    if (topicNames == NULL || topicCount <= 0) {
        kc_write_error(errorBuffer, errorBufferSize, "At least one topic is required");
        return -1;
    }

    if (initialOffset != KCConsumerGroupInitialOffsetEarliest &&
        initialOffset != KCConsumerGroupInitialOffsetLatest) {
        kc_write_error(errorBuffer, errorBufferSize, "Consumer group initial offset is invalid");
        return -1;
    }

    for (int32_t index = 0; index < topicCount; index++) {
        if (topicNames[index] == NULL || strlen(topicNames[index]) == 0) {
            kc_write_error(errorBuffer, errorBufferSize, "Topic name is required");
            return -1;
        }
        if (strncmp(topicNames[index], "__", 2) == 0) {
            kc_write_error(errorBuffer, errorBufferSize, "Kafka internal topics cannot be selected");
            return -1;
        }
    }

    rd_kafka_topic_partition_list_t *offsets = kc_prepare_consumer_group_offsets(
        client,
        topicNames,
        topicCount,
        initialOffset,
        timeoutMs,
        errorBuffer,
        errorBufferSize
    );
    if (offsets == NULL) {
        return -1;
    }

    /* Offset 已准备完成后再做实时同名校验，尽量缩短并发创建的竞态窗口。 */
    bool groupExists = false;
    if (kc_consumer_group_exists(
            client,
            groupID,
            timeoutMs,
            &groupExists,
            errorBuffer,
            errorBufferSize
        ) != 0) {
        rd_kafka_topic_partition_list_destroy(offsets);
        return -1;
    }

    if (groupExists) {
        char message[512] = {0};
        snprintf(message, sizeof(message), "Consumer group already exists: %s", groupID);
        kc_write_error(errorBuffer, errorBufferSize, message);
        rd_kafka_topic_partition_list_destroy(offsets);
        return -1;
    }

    int alterResult = kc_try_alter_consumer_group_offsets(
        client,
        groupID,
        offsets,
        timeoutMs,
        errorBuffer,
        errorBufferSize
    );
    if (alterResult < 0) {
        rd_kafka_topic_partition_list_destroy(offsets);
        return -1;
    }

    if (alterResult == 1) {
        if (kc_commit_consumer_group_offsets(
                client,
                groupID,
                offsets,
                timeoutMs,
                errorBuffer,
                errorBufferSize
            ) != 0) {
            rd_kafka_topic_partition_list_destroy(offsets);
            return -1;
        }
        if (creationStrategy != NULL) {
            *creationStrategy = KCConsumerGroupCreationStrategyOffsetCommit;
        }
    } else if (creationStrategy != NULL) {
        *creationStrategy = KCConsumerGroupCreationStrategyAlterOffsets;
    }

    rd_kafka_topic_partition_list_destroy(offsets);
    return 0;
}

void kc_kafka_message_snapshot_free(KCMessageSnapshot *snapshot) {
    if (snapshot == NULL || snapshot->messages == NULL) {
        return;
    }

    for (int i = 0; i < snapshot->messageCount; i++) {
        free((void *)snapshot->messages[i].key);
        free((void *)snapshot->messages[i].value);
    }

    free(snapshot->messages);
    snapshot->messages = NULL;
    snapshot->messageCount = 0;
}

int kc_kafka_client_fetch_consumer_group_detail(
    KCKafkaClient *client,
    const char *groupID,
    int timeoutMs,
    KCConsumerGroupDetailSnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (client == NULL || client->handle == NULL || groupID == NULL || groupID[0] == '\0' || snapshot == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client, consumer group ID or detail output is invalid");
        return -1;
    }
    memset(snapshot, 0, sizeof(*snapshot));
    rd_kafka_queue_t *queue = NULL;
    rd_kafka_event_t *describeEvent = NULL;
    const rd_kafka_ConsumerGroupDescription_t *description = NULL;
    char adminError[512] = {0};
    if (kc_request_consumer_group_description(
            client,
            groupID,
            timeoutMs,
            &queue,
            &describeEvent,
            &description,
            errorBuffer,
            errorBufferSize
        ) != 0) {
        return -1;
    }

    KCConsumerGroupInfo *group = &snapshot->group;
    group->groupID = kc_duplicate_string(rd_kafka_ConsumerGroupDescription_group_id(description));
    group->state = kc_duplicate_string(
        rd_kafka_consumer_group_state_name(rd_kafka_ConsumerGroupDescription_state(description))
    );
    rd_kafka_consumer_group_type_t groupType =
        rd_kafka_ConsumerGroupDescription_type(description);
    if (groupType == RD_KAFKA_CONSUMER_GROUP_TYPE_UNKNOWN) {
        groupType = RD_KAFKA_CONSUMER_GROUP_TYPE_CLASSIC;
    }
    group->type = kc_duplicate_string(rd_kafka_consumer_group_type_name(groupType));
    group->partitionAssignor =
        kc_duplicate_string(rd_kafka_ConsumerGroupDescription_partition_assignor(description));
    size_t memberCount = rd_kafka_ConsumerGroupDescription_member_count(description);
    if (memberCount > 0) {
        group->members = calloc(memberCount, sizeof(KCConsumerMemberInfo));
        if (group->members == NULL) goto detail_allocation_failed;
    }
    group->memberCount = (int32_t)memberCount;
    int topicCapacity = 0;
    for (size_t memberIndex = 0; memberIndex < memberCount; memberIndex++) {
        const rd_kafka_MemberDescription_t *memberDescription =
            rd_kafka_ConsumerGroupDescription_member(description, memberIndex);
        KCConsumerMemberInfo *member = &group->members[memberIndex];
        member->consumerID = kc_duplicate_string(rd_kafka_MemberDescription_consumer_id(memberDescription));
        member->clientID = kc_duplicate_string(rd_kafka_MemberDescription_client_id(memberDescription));
        member->groupInstanceID =
            kc_duplicate_string(rd_kafka_MemberDescription_group_instance_id(memberDescription));
        member->host = kc_duplicate_string(rd_kafka_MemberDescription_host(memberDescription));
        const rd_kafka_MemberAssignment_t *assignment =
            rd_kafka_MemberDescription_assignment(memberDescription);
        const rd_kafka_topic_partition_list_t *partitions =
            assignment != NULL ? rd_kafka_MemberAssignment_partitions(assignment) : NULL;
        if (partitions == NULL || partitions->cnt == 0) continue;
        member->assignments = calloc((size_t)partitions->cnt, sizeof(KCTopicPartitionAssignment));
        if (member->assignments == NULL) goto detail_allocation_failed;
        member->assignmentCount = partitions->cnt;
        for (int assignmentIndex = 0; assignmentIndex < partitions->cnt; assignmentIndex++) {
            const rd_kafka_topic_partition_t *partition = &partitions->elems[assignmentIndex];
            member->assignments[assignmentIndex].topic = kc_duplicate_string(partition->topic);
            member->assignments[assignmentIndex].partition = partition->partition;
            int updatedTopicCount = kc_add_unique_topic(
                &group->topics,
                &topicCapacity,
                group->topicCount,
                partition->topic
            );
            if (updatedTopicCount < 0) goto detail_allocation_failed;
            group->topicCount = updatedTopicCount;
        }
    }
    rd_kafka_event_destroy(describeEvent);

    /* 详情只读取目标组的提交位点。 */
    rd_kafka_ListConsumerGroupOffsets_t *offsetRequest =
        rd_kafka_ListConsumerGroupOffsets_new(groupID, NULL);
    rd_kafka_AdminOptions_t *offsetOptions =
        rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPOFFSETS);
    if (offsetRequest == NULL || offsetOptions == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to create consumer group offset request");
        if (offsetRequest != NULL) rd_kafka_ListConsumerGroupOffsets_destroy(offsetRequest);
        if (offsetOptions != NULL) rd_kafka_AdminOptions_destroy(offsetOptions);
        goto detail_failed_without_describe_event;
    }
    if (rd_kafka_AdminOptions_set_request_timeout(offsetOptions, timeoutMs, adminError, sizeof(adminError)) !=
        RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, adminError);
        rd_kafka_ListConsumerGroupOffsets_destroy(offsetRequest);
        rd_kafka_AdminOptions_destroy(offsetOptions);
        goto detail_failed_without_describe_event;
    }
    rd_kafka_ListConsumerGroupOffsets_t *offsetRequests[] = {offsetRequest};
    rd_kafka_ListConsumerGroupOffsets(client->handle, offsetRequests, 1, offsetOptions, queue);
    rd_kafka_event_t *offsetEvent = kc_wait_for_admin_result(queue, timeoutMs, errorBuffer, errorBufferSize);
    rd_kafka_ListConsumerGroupOffsets_destroy(offsetRequest);
    rd_kafka_AdminOptions_destroy(offsetOptions);
    if (offsetEvent == NULL) goto detail_failed_without_describe_event;
    const rd_kafka_ListConsumerGroupOffsets_result_t *offsetResult =
        rd_kafka_event_ListConsumerGroupOffsets_result(offsetEvent);
    size_t resultGroupCount = 0;
    const rd_kafka_group_result_t **resultGroups = offsetResult != NULL
        ? rd_kafka_ListConsumerGroupOffsets_result_groups(offsetResult, &resultGroupCount)
        : NULL;
    if (resultGroupCount != 1 || resultGroups == NULL || resultGroups[0] == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Consumer group offsets are empty");
        rd_kafka_event_destroy(offsetEvent);
        goto detail_failed_without_describe_event;
    }
    const rd_kafka_error_t *groupError = rd_kafka_group_result_error(resultGroups[0]);
    if (groupError != NULL) {
        kc_write_error(errorBuffer, errorBufferSize, rd_kafka_error_string(groupError));
        rd_kafka_event_destroy(offsetEvent);
        goto detail_failed_without_describe_event;
    }
    const rd_kafka_topic_partition_list_t *committedPartitions =
        rd_kafka_group_result_partitions(resultGroups[0]);
    int assignmentPartitionCount = 0;
    for (int memberIndex = 0; memberIndex < group->memberCount; memberIndex++) {
        assignmentPartitionCount += group->members[memberIndex].assignmentCount;
    }
    int committedPartitionCount = committedPartitions != NULL ? committedPartitions->cnt : 0;
    int partitionStatusCapacity = assignmentPartitionCount + committedPartitionCount;
    if (partitionStatusCapacity > 0) {
        group->partitionStatuses = calloc(
            (size_t)partitionStatusCapacity,
            sizeof(KCConsumerPartitionStatusInfo)
        );
        if (group->partitionStatuses == NULL) {
            rd_kafka_event_destroy(offsetEvent);
            goto detail_allocation_failed_without_describe_event;
        }
    }

    /* 先加入活跃成员的分配，确保尚未首次提交 Offset 的分区仍会出现在详情中。 */
    for (int memberIndex = 0; memberIndex < group->memberCount; memberIndex++) {
        KCConsumerMemberInfo *member = &group->members[memberIndex];
        for (int assignmentIndex = 0; assignmentIndex < member->assignmentCount; assignmentIndex++) {
            KCTopicPartitionAssignment *assignment = &member->assignments[assignmentIndex];
            if (kc_find_partition_status(group, assignment->topic, assignment->partition) != NULL) {
                continue;
            }

            KCConsumerPartitionStatusInfo *status =
                &group->partitionStatuses[group->partitionStatusCount++];
            status->topic = kc_duplicate_string(assignment->topic);
            status->partition = assignment->partition;
            status->committedOffset = -1;
            status->highWatermark = -1;
            status->lag = -1;
            status->consumerID = kc_duplicate_string(member->consumerID);
            status->clientID = kc_duplicate_string(member->clientID);
            status->host = kc_duplicate_string(member->host);
            if (status->topic == NULL) {
                rd_kafka_event_destroy(offsetEvent);
                goto detail_allocation_failed_without_describe_event;
            }
        }
    }

    /* 再合并已提交 Offset；只有未出现在 assignment 中的分区才增加 Topic 分区数。 */
    for (int i = 0; i < committedPartitionCount; i++) {
        const rd_kafka_topic_partition_t *partition = &committedPartitions->elems[i];
        KCConsumerPartitionStatusInfo *status =
            kc_find_partition_status(group, partition->topic, partition->partition);
        if (status == NULL) {
            status = &group->partitionStatuses[group->partitionStatusCount++];
            status->topic = kc_duplicate_string(partition->topic);
            status->partition = partition->partition;
            status->committedOffset = -1;
            status->highWatermark = -1;
            status->lag = -1;

            KCConsumerMemberInfo *member =
                kc_find_member_for_assignment(group, partition->topic, partition->partition);
            if (member != NULL) {
                status->consumerID = kc_duplicate_string(member->consumerID);
                status->clientID = kc_duplicate_string(member->clientID);
                status->host = kc_duplicate_string(member->host);
            }
            if (status->topic == NULL) {
                rd_kafka_event_destroy(offsetEvent);
                goto detail_allocation_failed_without_describe_event;
            }

            int updatedTopicCount = kc_add_unique_topic(
                &group->topics,
                &topicCapacity,
                group->topicCount,
                partition->topic
            );
            if (updatedTopicCount < 0) {
                rd_kafka_event_destroy(offsetEvent);
                goto detail_allocation_failed_without_describe_event;
            }
            group->topicCount = updatedTopicCount;
        }

        if (partition->err == RD_KAFKA_RESP_ERR_NO_ERROR) {
            status->committedOffset = partition->offset;
        }
    }
    rd_kafka_event_destroy(offsetEvent);
    if (kc_fill_consumer_group_latest_offsets(
            client,
            group,
            timeoutMs,
            errorBuffer,
            errorBufferSize
        ) != 0) {
        goto detail_failed_without_describe_event;
    }
    snapshot->hasGroup = 1;
    rd_kafka_queue_destroy(queue);
    return 0;

detail_allocation_failed:
    rd_kafka_event_destroy(describeEvent);
detail_allocation_failed_without_describe_event:
    kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate consumer group detail");
detail_failed_without_describe_event:
    kc_kafka_consumer_group_detail_free(snapshot);
    rd_kafka_queue_destroy(queue);
    return -1;
}

int kc_kafka_client_fetch_consumer_groups(
    KCKafkaClient *client,
    int timeoutMs,
    KCConsumerGroupSnapshot *snapshot,
    char *errorBuffer,
    size_t errorBufferSize
) {
    if (client == NULL || client->handle == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Kafka client is not initialized");
        return -1;
    }

    if (snapshot == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Consumer group snapshot output is required");
        return -1;
    }

    kc_consumer_group_snapshot_reset(snapshot);

    rd_kafka_queue_t *queue = rd_kafka_queue_new(client->handle);
    if (queue == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to create Kafka admin queue");
        return -1;
    }

    rd_kafka_AdminOptions_t *listOptions =
        rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPS);
    rd_kafka_AdminOptions_t *describeOptions =
        rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_DESCRIBECONSUMERGROUPS);
    char adminError[512] = {0};

    if (listOptions == NULL || describeOptions == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to create Kafka admin options");
        rd_kafka_queue_destroy(queue);
        if (listOptions != NULL) {
            rd_kafka_AdminOptions_destroy(listOptions);
        }
        if (describeOptions != NULL) {
            rd_kafka_AdminOptions_destroy(describeOptions);
        }
        return -1;
    }

    if (rd_kafka_AdminOptions_set_request_timeout(listOptions, timeoutMs, adminError, sizeof(adminError)) !=
            RD_KAFKA_RESP_ERR_NO_ERROR ||
        rd_kafka_AdminOptions_set_request_timeout(describeOptions, timeoutMs, adminError, sizeof(adminError)) !=
            RD_KAFKA_RESP_ERR_NO_ERROR) {
        kc_write_error(errorBuffer, errorBufferSize, adminError);
        rd_kafka_AdminOptions_destroy(listOptions);
        rd_kafka_AdminOptions_destroy(describeOptions);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    rd_kafka_ListConsumerGroups(client->handle, listOptions, queue);
    rd_kafka_event_t *listEvent = kc_wait_for_admin_result(queue, timeoutMs, errorBuffer, errorBufferSize);
    if (listEvent == NULL) {
        rd_kafka_AdminOptions_destroy(listOptions);
        rd_kafka_AdminOptions_destroy(describeOptions);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    const rd_kafka_ListConsumerGroups_result_t *listResult = rd_kafka_event_ListConsumerGroups_result(listEvent);
    if (listResult == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Unexpected Kafka admin result for consumer group listing");
        rd_kafka_event_destroy(listEvent);
        rd_kafka_AdminOptions_destroy(listOptions);
        rd_kafka_AdminOptions_destroy(describeOptions);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    size_t listedGroupCount = 0;
    const rd_kafka_ConsumerGroupListing_t **listedGroups =
        rd_kafka_ListConsumerGroups_result_valid(listResult, &listedGroupCount);

    if (listedGroupCount == 0) {
        rd_kafka_event_destroy(listEvent);
        rd_kafka_AdminOptions_destroy(listOptions);
        rd_kafka_AdminOptions_destroy(describeOptions);
        rd_kafka_queue_destroy(queue);
        return 0;
    }

    const char **groupIDs = (const char **)calloc(listedGroupCount, sizeof(char *));
    if (groupIDs == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate consumer group ID list");
        rd_kafka_event_destroy(listEvent);
        rd_kafka_AdminOptions_destroy(listOptions);
        rd_kafka_AdminOptions_destroy(describeOptions);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    for (size_t i = 0; i < listedGroupCount; i++) {
        groupIDs[i] = rd_kafka_ConsumerGroupListing_group_id(listedGroups[i]);
    }

    rd_kafka_DescribeConsumerGroups(client->handle, groupIDs, listedGroupCount, describeOptions, queue);
    rd_kafka_event_destroy(listEvent);
    free(groupIDs);
    rd_kafka_AdminOptions_destroy(listOptions);

    rd_kafka_event_t *describeEvent = kc_wait_for_admin_result(queue, timeoutMs, errorBuffer, errorBufferSize);
    if (describeEvent == NULL) {
        rd_kafka_AdminOptions_destroy(describeOptions);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    const rd_kafka_DescribeConsumerGroups_result_t *describeResult =
        rd_kafka_event_DescribeConsumerGroups_result(describeEvent);
    if (describeResult == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Unexpected Kafka admin result for consumer group description");
        rd_kafka_event_destroy(describeEvent);
        rd_kafka_AdminOptions_destroy(describeOptions);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    size_t describedGroupCount = 0;
    const rd_kafka_ConsumerGroupDescription_t **describedGroups =
        rd_kafka_DescribeConsumerGroups_result_groups(describeResult, &describedGroupCount);

    snapshot->groups = (KCConsumerGroupInfo *)calloc(describedGroupCount, sizeof(KCConsumerGroupInfo));
    if (describedGroupCount > 0 && snapshot->groups == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate consumer group snapshot");
        rd_kafka_event_destroy(describeEvent);
        rd_kafka_AdminOptions_destroy(describeOptions);
        rd_kafka_queue_destroy(queue);
        return -1;
    }

    for (size_t groupIndex = 0; groupIndex < describedGroupCount; groupIndex++) {
        const rd_kafka_ConsumerGroupDescription_t *groupDescription = describedGroups[groupIndex];
        const rd_kafka_error_t *groupError = rd_kafka_ConsumerGroupDescription_error(groupDescription);
        if (groupError != NULL) {
            kc_write_error(errorBuffer, errorBufferSize, rd_kafka_error_string(groupError));
            kc_kafka_consumer_groups_free(snapshot);
            rd_kafka_event_destroy(describeEvent);
            rd_kafka_AdminOptions_destroy(describeOptions);
            rd_kafka_queue_destroy(queue);
            return -1;
        }

        KCConsumerGroupInfo *group = &snapshot->groups[groupIndex];
        group->groupID = kc_duplicate_string(rd_kafka_ConsumerGroupDescription_group_id(groupDescription));
        group->state =
            kc_duplicate_string(rd_kafka_consumer_group_state_name(rd_kafka_ConsumerGroupDescription_state(groupDescription)));
        group->type =
            kc_duplicate_string(rd_kafka_consumer_group_type_name(rd_kafka_ConsumerGroupDescription_type(groupDescription)));
        group->partitionAssignor =
            kc_duplicate_string(rd_kafka_ConsumerGroupDescription_partition_assignor(groupDescription));

        size_t memberCount = rd_kafka_ConsumerGroupDescription_member_count(groupDescription);
        group->members = (KCConsumerMemberInfo *)calloc(memberCount, sizeof(KCConsumerMemberInfo));
        group->memberCount = (int32_t)memberCount;

        size_t topicCapacity = 0;
        for (size_t memberIndex = 0; memberIndex < memberCount; memberIndex++) {
            const rd_kafka_MemberDescription_t *memberDescription =
                rd_kafka_ConsumerGroupDescription_member(groupDescription, memberIndex);
            const rd_kafka_MemberAssignment_t *assignment =
                rd_kafka_MemberDescription_assignment(memberDescription);
            const rd_kafka_topic_partition_list_t *partitions =
                assignment != NULL ? rd_kafka_MemberAssignment_partitions(assignment) : NULL;

            if (partitions != NULL) {
                topicCapacity += (size_t)partitions->cnt;
            }
        }

        int topicCapacityInt = (int)topicCapacity;
        group->topics = topicCapacity > 0 ? (KCTopicInfo *)calloc(topicCapacity, sizeof(KCTopicInfo)) : NULL;

        for (size_t memberIndex = 0; memberIndex < memberCount; memberIndex++) {
            const rd_kafka_MemberDescription_t *memberDescription =
                rd_kafka_ConsumerGroupDescription_member(groupDescription, memberIndex);
            KCConsumerMemberInfo *member = &group->members[memberIndex];

            member->consumerID = kc_duplicate_string(rd_kafka_MemberDescription_consumer_id(memberDescription));
            member->clientID = kc_duplicate_string(rd_kafka_MemberDescription_client_id(memberDescription));
            member->groupInstanceID =
                kc_duplicate_string(rd_kafka_MemberDescription_group_instance_id(memberDescription));
            member->host = kc_duplicate_string(rd_kafka_MemberDescription_host(memberDescription));

            const rd_kafka_MemberAssignment_t *assignment =
                rd_kafka_MemberDescription_assignment(memberDescription);
            const rd_kafka_topic_partition_list_t *partitions =
                assignment != NULL ? rd_kafka_MemberAssignment_partitions(assignment) : NULL;

            if (partitions != NULL && partitions->cnt > 0) {
                member->assignments = (KCTopicPartitionAssignment *)calloc(
                    (size_t)partitions->cnt,
                    sizeof(KCTopicPartitionAssignment)
                );
                member->assignmentCount = partitions->cnt;

                for (int assignmentIndex = 0; assignmentIndex < partitions->cnt; assignmentIndex++) {
                    const rd_kafka_topic_partition_t *partition = &partitions->elems[assignmentIndex];
                    member->assignments[assignmentIndex].topic = kc_duplicate_string(partition->topic);
                    member->assignments[assignmentIndex].partition = partition->partition;
                    int updatedTopicCount = kc_add_unique_topic(
                        &group->topics,
                        &topicCapacityInt,
                        group->topicCount,
                        partition->topic
                    );
                    if (updatedTopicCount < 0) {
                        kc_write_error(errorBuffer, errorBufferSize, "Failed to expand consumer group topic list");
                        kc_kafka_consumer_groups_free(snapshot);
                        rd_kafka_event_destroy(describeEvent);
                        rd_kafka_AdminOptions_destroy(describeOptions);
                        rd_kafka_queue_destroy(queue);
                        return -1;
                    }
                    group->topicCount = updatedTopicCount;
                }
            }
        }

        rd_kafka_ListConsumerGroupOffsets_t *listOffsets =
            rd_kafka_ListConsumerGroupOffsets_new(group->groupID, NULL);
        if (listOffsets != NULL) {
            rd_kafka_AdminOptions_t *offsetOptions =
                rd_kafka_AdminOptions_new(client->handle, RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPOFFSETS);

            if (offsetOptions != NULL &&
                rd_kafka_AdminOptions_set_request_timeout(offsetOptions, timeoutMs, adminError, sizeof(adminError)) ==
                    RD_KAFKA_RESP_ERR_NO_ERROR) {
                rd_kafka_ListConsumerGroupOffsets_t *requests[] = {listOffsets};
                rd_kafka_ListConsumerGroupOffsets(client->handle, requests, 1, offsetOptions, queue);

                rd_kafka_event_t *offsetEvent = kc_wait_for_admin_result(queue, timeoutMs, errorBuffer, errorBufferSize);
                if (offsetEvent == NULL) {
                    kc_kafka_consumer_groups_free(snapshot);
                    rd_kafka_AdminOptions_destroy(offsetOptions);
                    rd_kafka_ListConsumerGroupOffsets_destroy(listOffsets);
                    rd_kafka_event_destroy(describeEvent);
                    rd_kafka_AdminOptions_destroy(describeOptions);
                    rd_kafka_queue_destroy(queue);
                    return -1;
                }

                const rd_kafka_ListConsumerGroupOffsets_result_t *offsetResult =
                    rd_kafka_event_ListConsumerGroupOffsets_result(offsetEvent);
                if (offsetResult != NULL) {
                    size_t resultGroupCount = 0;
                    const rd_kafka_group_result_t **resultGroups =
                        rd_kafka_ListConsumerGroupOffsets_result_groups(offsetResult, &resultGroupCount);

                    if (resultGroupCount > 0 && resultGroups[0] != NULL) {
                        const rd_kafka_topic_partition_list_t *partitions =
                            rd_kafka_group_result_partitions(resultGroups[0]);

                        if (partitions != NULL && partitions->cnt > 0) {
                            group->partitionStatuses = (KCConsumerPartitionStatusInfo *)calloc(
                                (size_t)partitions->cnt,
                                sizeof(KCConsumerPartitionStatusInfo)
                            );

                            if (group->partitionStatuses == NULL) {
                                kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate consumer partition statuses");
                                rd_kafka_event_destroy(offsetEvent);
                                rd_kafka_AdminOptions_destroy(offsetOptions);
                                rd_kafka_ListConsumerGroupOffsets_destroy(listOffsets);
                                kc_kafka_consumer_groups_free(snapshot);
                                rd_kafka_event_destroy(describeEvent);
                                rd_kafka_AdminOptions_destroy(describeOptions);
                                rd_kafka_queue_destroy(queue);
                                return -1;
                            }

                            for (int partitionIndex = 0; partitionIndex < partitions->cnt; partitionIndex++) {
                                const rd_kafka_topic_partition_t *partition = &partitions->elems[partitionIndex];
                                KCConsumerPartitionStatusInfo *status = &group->partitionStatuses[partitionIndex];
                                int64_t lowWatermark = -1;
                                int64_t highWatermark = -1;

                                status->topic = kc_duplicate_string(partition->topic);
                                status->partition = partition->partition;
                                status->committedOffset = partition->offset;
                                status->highWatermark = -1;
                                status->lag = -1;

                                KCConsumerMemberInfo *assignedMember =
                                    kc_find_member_for_assignment(group, partition->topic, partition->partition);
                                if (assignedMember != NULL) {
                                    status->consumerID = kc_duplicate_string(assignedMember->consumerID);
                                    status->clientID = kc_duplicate_string(assignedMember->clientID);
                                    status->host = kc_duplicate_string(assignedMember->host);
                                }

                                int updatedTopicCount = kc_add_unique_topic(
                                    &group->topics,
                                    &topicCapacityInt,
                                    group->topicCount,
                                    partition->topic
                                );
                                if (updatedTopicCount < 0) {
                                    kc_write_error(errorBuffer, errorBufferSize, "Failed to expand consumer group topic list");
                                    rd_kafka_event_destroy(offsetEvent);
                                    rd_kafka_AdminOptions_destroy(offsetOptions);
                                    rd_kafka_ListConsumerGroupOffsets_destroy(listOffsets);
                                    kc_kafka_consumer_groups_free(snapshot);
                                    rd_kafka_event_destroy(describeEvent);
                                    rd_kafka_AdminOptions_destroy(describeOptions);
                                    rd_kafka_queue_destroy(queue);
                                    return -1;
                                }
                                group->topicCount = updatedTopicCount;

                                if (rd_kafka_query_watermark_offsets(
                                        client->handle,
                                        partition->topic,
                                        partition->partition,
                                        &lowWatermark,
                                        &highWatermark,
                                        timeoutMs
                                    ) == RD_KAFKA_RESP_ERR_NO_ERROR) {
                                    status->highWatermark = highWatermark;
                                    if (partition->offset >= 0) {
                                        status->lag = highWatermark - partition->offset;
                                        if (status->lag < 0) {
                                            status->lag = 0;
                                        }
                                    }
                                }
                            }

                            group->partitionStatusCount = partitions->cnt;
                        }
                    }
                }

                rd_kafka_event_destroy(offsetEvent);
            }

            if (offsetOptions != NULL) {
                rd_kafka_AdminOptions_destroy(offsetOptions);
            }
            rd_kafka_ListConsumerGroupOffsets_destroy(listOffsets);
        }
    }

    snapshot->groupCount = (int32_t)describedGroupCount;
    rd_kafka_event_destroy(describeEvent);
    rd_kafka_AdminOptions_destroy(describeOptions);
    rd_kafka_queue_destroy(queue);
    return 0;
}
