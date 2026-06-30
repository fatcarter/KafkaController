#include "KafkaBridge.h"

#include <librdkafka/rdkafka.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

struct KCKafkaClient {
    rd_kafka_t *handle;
    char *bootstrapServers;
};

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

KCKafkaClient *kc_kafka_client_create(const char *bootstrapServers, char *errorBuffer, size_t errorBufferSize) {
    if (bootstrapServers == NULL || strlen(bootstrapServers) == 0) {
        kc_write_error(errorBuffer, errorBufferSize, "bootstrap.servers is required");
        return NULL;
    }

    rd_kafka_conf_t *configuration = rd_kafka_conf_new();
    char configError[512] = {0};
    if (rd_kafka_conf_set(configuration, "bootstrap.servers", bootstrapServers, configError, sizeof(configError)) != RD_KAFKA_CONF_OK) {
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

    KCKafkaClient *client = (KCKafkaClient *)malloc(sizeof(KCKafkaClient));
    if (client == NULL) {
        kc_write_error(errorBuffer, errorBufferSize, "Failed to allocate Kafka client");
        rd_kafka_destroy(handle);
        return NULL;
    }

    client->handle = handle;
    client->bootstrapServers = kc_duplicate_string(bootstrapServers);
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
    free(client);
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
    char *errorBuffer,
    size_t errorBufferSize
) {
    rd_kafka_conf_t *configuration = rd_kafka_conf_new();
    char configError[512] = {0};
    char groupID[128] = {0};
    snprintf(groupID, sizeof(groupID), "kafka-controller-reader-%lld", (long long)time(NULL));

    if (rd_kafka_conf_set(configuration, "bootstrap.servers", bootstrapServers, configError, sizeof(configError)) != RD_KAFKA_CONF_OK ||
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

    rd_kafka_t *consumer = kc_create_consumer_handle(client->bootstrapServers, errorBuffer, errorBufferSize);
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
                    group->topicCount = kc_add_unique_topic(
                        &group->topics,
                        &topicCapacityInt,
                        group->topicCount,
                        partition->topic
                    );
                    if (group->topicCount < 0) {
                        kc_write_error(errorBuffer, errorBufferSize, "Failed to expand consumer group topic list");
                        kc_kafka_consumer_groups_free(snapshot);
                        rd_kafka_event_destroy(describeEvent);
                        rd_kafka_AdminOptions_destroy(describeOptions);
                        rd_kafka_queue_destroy(queue);
                        return -1;
                    }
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

                                group->topicCount = kc_add_unique_topic(
                                    &group->topics,
                                    &topicCapacityInt,
                                    group->topicCount,
                                    partition->topic
                                );
                                if (group->topicCount < 0) {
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
