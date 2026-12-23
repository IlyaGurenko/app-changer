package ru.itone.illya4gurenko.dto;

import io.quarkus.runtime.annotations.RegisterForReflection;

import java.math.BigDecimal;
import java.util.Map;

/**
 * Результат выполнения хранимой процедуры расчета балансов в базе данных.
 */
@RegisterForReflection
public record ProcedureResult(
        int code,
        String message,
        Map<String, CalculatedBalance> balancesByAccount
) {
    /**
     * Рассчитанные значения баланса счета до и после выполнения операции.
     */
    @RegisterForReflection
    public record CalculatedBalance(BigDecimal oldTbal, BigDecimal newTbal) {}
}
