package ru.itone.illya4gurenko.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.eclipse.microprofile.config.spi.ConfigSource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Источник внешней конфигурации, загружающий параметры из сервиса sys-config-server с приоритетом выше локальных файлов.
 * Если переменные активации не заданы, источник остается пассивным и не выполняет сетевых запросов.
 */
public class ConfigServerConfigSource implements ConfigSource {

    private static final String NAME = "sys-config-server";
    private static final int ORDINAL = 260;
    private static final String DEFAULT_URL = "http://sys-config-server:8080";

    private final Map<String, String> properties;

    /**
     * Инициализирует источник и загружает свойства конфигурации при его активации.
     */
    public ConfigServerConfigSource() {
        this.properties = loadProperties();
    }

    /**
     * Возвращает имя источника конфигурации.
     */
    @Override
    public String getName() {
        return NAME;
    }

    /**
     * Возвращает приоритет источника конфигурации.
     */
    @Override
    public int getOrdinal() {
        return ORDINAL;
    }

    /**
     * Возвращает неизменяемое множество имен загруженных свойств.
     */
    @Override
    public Set<String> getPropertyNames() {
        return Collections.unmodifiableSet(properties.keySet());
    }

    /**
     * Возвращает значение свойства по его имени.
     */
    @Override
    public String getValue(String propertyName) {
        return properties.get(propertyName);
    }

    /**
     * Определяет параметры подключения и загружает свойства конфигурации с сервера.
     */
    private Map<String, String> loadProperties() {
        String explicitUrl = setting("SYS_CONFIG_SERVER_URL");
        boolean enabledByFlag = Boolean.parseBoolean(settingOrDefault("SYS_CONFIG_ENABLED", "false"));
        boolean disabled = "false".equalsIgnoreCase(settingOrDefault("SYS_CONFIG_ENABLED", "false").trim());
        boolean enabled = !disabled && (explicitUrl != null || enabledByFlag);

        if (!enabled) {
            return Map.of();
        }

        String baseUrl = stripTrailingSlash(explicitUrl != null ? explicitUrl : DEFAULT_URL);
        String profile = settingOrDefault("SYS_CONFIG_PROFILE", "docker");
        String application = settingOrDefault("SYS_CONFIG_APPLICATION", "app-changer");
        int retries = intSetting("SYS_CONFIG_RETRIES", 10);
        long delayMs = longSetting("SYS_CONFIG_RETRY_DELAY_MS", 3000);
        boolean failFast = !"false".equalsIgnoreCase(settingOrDefault("SYS_CONFIG_FAIL_FAST", "true"));

        String url = baseUrl + "/api/v1/config/" + application + "/" + profile;
        try {
            return fetch(url, retries, delayMs);
        } catch (Exception e) {
            if (failFast) {
                throw new IllegalStateException("Failed to load configuration from " + url, e);
            }
            // SLF4J/JBoss LogManager еще не сконфигурированы на этапе ранней инициализации SmallRye Config
            System.err.println("Config server: failed to load configuration from url=" + url
                    + ", continuing with local configuration: " + e.getMessage());
            return Map.of();
        }
    }

    /**
     * Выполняет загрузку конфигурации с заданным числом повторных попыток и задержкой.
     */
    private Map<String, String> fetch(String url, int retries, long delayMs) throws Exception {
        Exception last = null;
        for (int attempt = 1; attempt <= retries; attempt++) {
            try {
                return fetchOnce(url);
            } catch (Exception e) {
                last = e;
                // SLF4J/JBoss LogManager еще не сконфигурированы на этапе ранней инициализации SmallRye Config
                System.err.println("Config server: fetch attempt failed, attempt=" + attempt + "/" + retries
                        + ", url=" + url + ", error=" + e.getMessage());
                if (attempt < retries && delayMs > 0) {
                    Thread.sleep(delayMs);
                }
            }
        }
        throw last != null ? last : new IllegalStateException("Failed to fetch config: " + url);
    }

    /**
     * Выполняет одиночный HTTP-запрос к серверу конфигурации и разбирает JSON-ответ в карту свойств.
     */
    private Map<String, String> fetchOnce(String url) throws Exception {
        // Клиент создаётся в рантайме: статический HttpClient попадает в image heap
        // и ломает native-image (initialize-at-run-time для jdk.internal.net.http.*).
        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .build();
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(5))
                .GET()
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("sys-config-server returned HTTP " + response.statusCode());
        }

        JsonNode root = new ObjectMapper().readTree(response.body());
        JsonNode propertiesNode = root.get("properties");
        Map<String, String> result = new LinkedHashMap<>();
        if (propertiesNode != null && propertiesNode.isObject()) {
            propertiesNode.fields().forEachRemaining(entry -> {
                JsonNode value = entry.getValue();
                if (value != null && !value.isNull()) {
                    result.put(entry.getKey(), value.asText());
                }
            });
        }
        return result;
    }

    /**
     * Читает параметр из переменных окружения или системных свойств JVM.
     */
    private static String setting(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            value = System.getProperty(name);
        }
        return value == null || value.isBlank() ? null : value.trim();
    }

    /**
     * Читает строковый параметр с возвратом значения по умолчанию при его отсутствии.
     */
    private static String settingOrDefault(String name, String defaultValue) {
        String value = setting(name);
        return value == null ? defaultValue : value;
    }

    /**
     * Читает целочисленный параметр с возвратом значения по умолчанию при отсутствии или ошибке формата.
     */
    private static int intSetting(String name, int defaultValue) {
        String value = setting(name);
        try {
            return value == null ? defaultValue : Integer.parseInt(value);
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    /**
     * Читает параметр типа long с возвратом значения по умолчанию при отсутствии или ошибке формата.
     */
    private static long longSetting(String name, long defaultValue) {
        String value = setting(name);
        try {
            return value == null ? defaultValue : Long.parseLong(value);
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    /**
     * Удаляет завершающий символ слеша из URL при его наличии.
     */
    private static String stripTrailingSlash(String value) {
        return value.endsWith("/") ? value.substring(0, value.length() - 1) : value;
    }
}
