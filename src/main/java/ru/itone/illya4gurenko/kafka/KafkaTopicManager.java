package ru.itone.illya4gurenko.kafka;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.itone.illya4gurenko.config.AppConfig;

import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * Менеджер автоматического создания топиков Kafka и проверки числа их партиций.
 */
@ApplicationScoped
public class KafkaTopicManager {
    private static final Logger log = LoggerFactory.getLogger(KafkaTopicManager.class);

    @Inject
    AppConfig appConfig;

    /**
     * Проверяет существование топика Kafka и при необходимости создает его или увеличивает число партиций.
     */
    public void ensureTopicPartitions(String topicName, int targetPartitions) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, appConfig.getKafkaBootstrapServers());

        try (AdminClient admin = AdminClient.create(props)) {
            Set<String> existingTopics = admin.listTopics().names().get();

            if (!existingTopics.contains(topicName)) {
                // Если топика нет, создаем его сразу с нужным числом партиций
                NewTopic newTopic = new NewTopic(topicName, targetPartitions, (short) 1);
                admin.createTopics(Collections.singletonList(newTopic)).all().get();
                log.info("Created Kafka topic: topic={}, partitions={}", topicName, targetPartitions);
            } else {
                // Если топик уже существует, проверяем текущее число партиций
                TopicDescription desc = admin.describeTopics(Collections.singletonList(topicName))
                        .topicNameValues().get(topicName).get();

                int currentPartitions = desc.partitions().size();
                if (currentPartitions < targetPartitions) {
                    admin.createPartitions(Map.of(topicName, NewPartitions.increaseTo(targetPartitions)))
                            .all().get();
                    log.info("Increased Kafka topic partitions: topic={}, from={}, to={}",
                            topicName, currentPartitions, targetPartitions);
                } else {
                    log.info("Kafka topic already configured: topic={}, partitions={}", topicName, currentPartitions);
                }
            }
        } catch (Exception e) {
            log.warn("Failed to configure Kafka topic partitions: topic={}, reason={}", topicName, e.getMessage());
        }
    }
}
