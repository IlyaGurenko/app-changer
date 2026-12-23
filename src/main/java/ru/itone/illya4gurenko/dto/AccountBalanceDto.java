package ru.itone.illya4gurenko.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.quarkus.runtime.annotations.RegisterForReflection;

import java.math.BigDecimal;

/**
 * Данные о балансах счета до и после выполнения операции при успешной обработке.
 */
@RegisterForReflection
@JsonInclude(JsonInclude.Include.NON_NULL)
public record AccountBalanceDto(
        BigDecimal oldTbal,
        BigDecimal newTbal,
        String operation
) {}
