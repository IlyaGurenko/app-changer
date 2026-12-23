package ru.itone.illya4gurenko.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.quarkus.runtime.annotations.RegisterForReflection;

/**
 * Результат обработки отдельного события в исходящем ответе Kafka.
 */
@RegisterForReflection
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ResponseEventDto(
        String entityValue,
        String entityId,
        String status,
        AccountBalanceDto data,
        ErrorDto error
) {}
