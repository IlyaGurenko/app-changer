package ru.itone.illya4gurenko.config;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import ru.itone.illya4gurenko.security.AESCryptoService;

/**
 * Конфигурационные параметры приложения, загружаемые из настроек Quarkus.
 */
@ApplicationScoped
public class AppConfig {

    @ConfigProperty(name = "app-changer.kafka.bootstrap-servers", defaultValue = "localhost:9092")
    String kafkaBootstrapServers;

    @ConfigProperty(name = "app-changer.kafka.group-id", defaultValue = "app-changer-group")
    String kafkaGroupId;

    @ConfigProperty(name = "app-changer.node-id", defaultValue = "162")
    String nodeId;

    @ConfigProperty(name = "app-changer.dispatcher.enabled", defaultValue = "true")
    boolean dispatcherEnabled;

    @ConfigProperty(name = "app-changer.dispatcher.url", defaultValue = "http://localhost:8085/get-datasoure-by-account")
    String dispatcherUrl;

    @ConfigProperty(name = "quarkus.datasource.jdbc.url", defaultValue = "")
    String defaultJdbcUrl;

    @ConfigProperty(name = "app-changer.dispatcher.username", defaultValue = "APP_CHANGER")
    String dispatcherUsername;

    @ConfigProperty(name = "app-changer.dispatcher.password", defaultValue = "xP7Llfm/e2eItNeGlxNYnQ==")
    String dispatcherPassword;

    @Inject
    AESCryptoService cryptoService;

    /**
     * Формирует заголовок Basic-аутентификации для обращений к сервису app-dispatcher.
     */
    public String getDispatcherBasicAuthHeader() {
        return cryptoService.buildBasicAuthHeader(dispatcherUsername, dispatcherPassword);
    }

    /**
     * Возвращает список адресов брокеров Kafka.
     */
    public String getKafkaBootstrapServers() {
        return kafkaBootstrapServers;
    }

    /**
     * Возвращает идентификатор группы консьюмера Kafka по умолчанию.
     */
    public String getKafkaGroupId() {
        return kafkaGroupId;
    }

    /**
     * Возвращает идентификатор текущей ноды приложения.
     */
    public String getNodeId() {
        return nodeId;
    }

    /**
     * Возвращает URL эндпоинта сервиса app-dispatcher.
     */
    public String getDispatcherUrl() {
        return dispatcherUrl;
    }

    /**
     * Возвращает признак включенной маршрутизации через сервис app-dispatcher.
     */
    public boolean isDispatcherEnabled() {
        return dispatcherEnabled;
    }

    /**
     * Возвращает JDBC URL основного источника данных приложения.
     */
    public String getDefaultJdbcUrl() {
        return defaultJdbcUrl;
    }
}
