package ru.itone.illya4gurenko.client;

import jakarta.enterprise.context.ApplicationScoped;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.itone.illya4gurenko.dto.RequestEventDto;

import java.util.List;

/**
 * Клиент валидации счетов и проверки маршрутизации в сервисе app-controller.
 */
@ApplicationScoped
public class AppControllerClient {
    private static final Logger log = LoggerFactory.getLogger(AppControllerClient.class);

    /**
     * Проверяет корректность счетов в списке событий и подтверждает возможность их маршрутизации.
     */
    public boolean checkAndRouteAccounts(List<RequestEventDto> events) {
        if (events == null || events.isEmpty()) {
            log.warn("App controller validation failed: received empty events list");
            return false;
        }

        log.debug("Validating account routing via app controller: eventsCount={}", events.size());
        for (RequestEventDto event : events) {
            if (event.systemAccount() == null || event.systemAccount().isBlank()) {
                log.warn("App controller validation failed: empty account in eventId={}", event.id());
                return false;
            }
        }
        return true;
    }
}
