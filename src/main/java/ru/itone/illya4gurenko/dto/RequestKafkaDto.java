package ru.itone.illya4gurenko.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import io.quarkus.runtime.annotations.RegisterForReflection;

import java.util.List;

/**
 * Корневая структура входящего JSON-сообщения из топика Kafka.
 */
@RegisterForReflection
@JsonIgnoreProperties(ignoreUnknown = true)
public record RequestKafkaDto(
        Long actualTimestamp,
        String systemId,
        String requestId,
        String eventType,
        String entityType,
        List<RequestEventDto> events
) {}
