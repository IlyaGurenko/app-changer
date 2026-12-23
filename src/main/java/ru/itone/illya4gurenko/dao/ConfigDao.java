package ru.itone.illya4gurenko.dao;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.transaction.Transactional;
import ru.itone.illya4gurenko.entity.AppChangerConfig;

/**
 * Слой доступа к данным конфигурации систем в базе данных.
 */
@ApplicationScoped
public class ConfigDao {

    /**
     * Выполняет поиск записи конфигурации по идентификатору системы.
     */
    @Transactional
    public AppChangerConfig findBySystemId(String systemId) {
        return AppChangerConfig.find("systemId", systemId).firstResult();
    }
}
