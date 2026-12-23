package ru.itone.illya4gurenko.util;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * Утилитный класс для сериализации объектов в JSON и десериализации JSON-строк.
 */
public final class JsonUtils {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    /**
     * Закрытый конструктор для запрета создания экземпляров утилитного класса.
     */
    private JsonUtils() {}

    /**
     * Возвращает предварительно настроенный экземпляр ObjectMapper.
     */
    public static ObjectMapper getMapper() {
        return MAPPER;
    }

    /**
     * Десериализует JSON-строку в объект указанного класса.
     */
    public static <T> T fromJson(String json, Class<T> clazz) {
        try {
            return MAPPER.readValue(json, clazz);
        } catch (Exception e) {
            String preview = (json != null && json.length() > 150) ? json.substring(0, 150) + "..." : json;
            throw new RuntimeException("failed to deserialize json: " + preview, e);
        }
    }

    /**
     * Сериализует переданный объект в JSON-строку.
     */
    public static String toJson(Object obj) {
        try {
            return MAPPER.writeValueAsString(obj);
        } catch (Exception e) {
            throw new RuntimeException("failed to serialize object to json", e);
        }
    }
}
