package ru.itone.illya4gurenko.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import ru.itone.illya4gurenko.dto.ErrorDto;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("Тесты JsonUtils")
class JsonUtilsTest {

    @Test
    @DisplayName("Получение сконфигурированного ObjectMapper")
    void testGetMapper() {
        assertNotNull(JsonUtils.getMapper());
    }

    @Test
    @DisplayName("Сериализация объекта в JSON")
    void testToJson() {
        ErrorDto dto = new ErrorDto("400", "Bad request");
        String json = JsonUtils.toJson(dto);
        assertTrue(json.contains("400"));
    }

    @Test
    @DisplayName("Успешная десериализация объекта из JSON")
    void testFromJson() {
        String json = "{\"code\":\"200\",\"message\":\"OK\"}";
        ErrorDto dto = JsonUtils.fromJson(json, ErrorDto.class);
        assertEquals("200", dto.code());
    }

    @Test
    @DisplayName("Выброс исключения при десериализации некорректного JSON")
    void testFromJsonException() {
        assertThrows(RuntimeException.class, () -> JsonUtils.fromJson("invalid-json", ErrorDto.class));
    }
}

