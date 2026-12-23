package ru.itone.illya4gurenko.dto.dispatcher.request;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.quarkus.runtime.annotations.RegisterForReflection;
import ru.itone.illya4gurenko.dto.dispatcher.DispatcherErrorDto;

/**
 * Корневое тело JSON-запроса к сервису маршрутизации app-dispatcher.
 */
@RegisterForReflection
@JsonInclude(JsonInclude.Include.NON_NULL)
public record DispatcherRequestBodyDto(
        DispatcherRequestDataDto data,
        String status,
        DispatcherErrorDto error
) {}
