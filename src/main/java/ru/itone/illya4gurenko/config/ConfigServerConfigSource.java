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
 * Источник конфигурации из sys-config-server.
 *
 * Приоритет (ordinal = 260):
 *   env (300) > system properties (400)
 *   env (300) > sys-config-server (260) > локальный application.properties (250) > defaults (100)
 *
 * Активация: SYS_CONFIG_ENABLED=true или задан SYS_CONFIG_SERVER_URL.
 * Если ничего не задано (например, при native-сборке внутри Docker), источник полностью пассивен
 * и сетевых вызовов не делает.
 */
public class ConfigServerConfigSource implements ConfigSource {

    private static final String NAME = "sys-config-server";
    private static final int ORDINAL = 260;
    private static final String DEFAULT_URL = "http://sys-config-server:8080";

    private final Map<String, String> properties;

    public ConfigServerConfigSource() {
        this.properties = loadProperties();
    }

    @Override
    public String getName() {
        return NAME;
    }

    @Override
    public int getOrdinal() {
        return ORDINAL;
    }

    @Override
    public Set<String> getPropertyNames() {
        return Collections.unmodifiableSet(properties.keySet());
    }

    @Override
    public String getValue(String propertyName) {
        return properties.get(propertyName);
    }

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
            System.err.println("sys-config-server: failed to load configuration from " + url
                    + ", continuing with local configuration: " + e);
            return Map.of();
        }
    }

    private Map<String, String> fetch(String url, int retries, long delayMs) throws Exception {
        Exception last = null;
        for (int attempt = 1; attempt <= retries; attempt++) {
            try {
                return fetchOnce(url);
            } catch (Exception e) {
                last = e;
                System.err.println("sys-config-server: attempt " + attempt + "/" + retries
                        + " to load " + url + " failed: " + e);
                if (attempt < retries && delayMs > 0) {
                    Thread.sleep(delayMs);
                }
            }
        }
        throw last != null ? last : new IllegalStateException("Failed to fetch config: " + url);
    }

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

    private static String setting(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            value = System.getProperty(name);
        }
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static String settingOrDefault(String name, String defaultValue) {
        String value = setting(name);
        return value == null ? defaultValue : value;
    }

    private static int intSetting(String name, int defaultValue) {
        String value = setting(name);
        try {
            return value == null ? defaultValue : Integer.parseInt(value);
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private static long longSetting(String name, long defaultValue) {
        String value = setting(name);
        try {
            return value == null ? defaultValue : Long.parseLong(value);
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private static String stripTrailingSlash(String value) {
        return value.endsWith("/") ? value.substring(0, value.length() - 1) : value;
    }
}
