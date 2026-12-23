package ru.itone.illya4gurenko.dto.dispatcher.request;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.quarkus.runtime.annotations.RegisterForReflection;

import java.util.List;

/**
 * Блок данных запроса к сервису app-dispatcher со списком запрашиваемых счетов.
 */
@RegisterForReflection
@JsonInclude(JsonInclude.Include.NON_NULL)
public record DispatcherRequestDataDto(
        String systemId,
        String requestId,
        List<String> account
) {}
