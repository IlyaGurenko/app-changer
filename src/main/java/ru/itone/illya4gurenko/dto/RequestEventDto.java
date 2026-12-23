package ru.itone.illya4gurenko.dto;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import io.quarkus.runtime.annotations.RegisterForReflection;

import java.math.BigDecimal;

/**
 * Отдельное событие операции по счету из массива входящего сообщения Kafka.
 */
@RegisterForReflection
@JsonIgnoreProperties(ignoreUnknown = true)
public record RequestEventDto(
        String id,
        String systemAccount,
        String currency,
        @JsonAlias({"XALFA", "xalfa"})
        BigDecimal xalfa,
        String operation
) {}
