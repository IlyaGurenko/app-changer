package ru.itone.illya4gurenko.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Measurement;
import io.micrometer.core.instrument.Meter;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.context.propagation.TextMapSetter;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import io.micrometer.core.instrument.MeterRegistry;
import ru.itone.illya4gurenko.config.AppConfig;
import ru.itone.illya4gurenko.dto.dispatcher.response.DispatcherResponseBodyDto;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

/**
 * rest-клиент для взаимодействия с сервисом app-dispatcher
 */
@ApplicationScoped
public class DispatcherClient {

    private static final String LOOKUP_METRIC = "itone_changer_dispatcher_lookup_total";

    private static final TextMapSetter<HttpRequest.Builder> TRACE_HEADER_SETTER =
            (carrier, key, value) -> {
                if (carrier != null && key != null && value != null) {
                    carrier.header(key, value);
                }
            };

    private final AppConfig appConfig;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;

    @Inject
    MeterRegistry meterRegistry;

    @Inject
    public DispatcherClient(AppConfig appConfig, ObjectMapper objectMapper) {
        this(appConfig, objectMapper, HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build());
    }

    /**
     * конструктор клиента диспетчера для внедрения зависимостей и тестов
     */
    public DispatcherClient(AppConfig appConfig, ObjectMapper objectMapper, HttpClient httpClient) {
        this.appConfig = appConfig;
        this.objectMapper = objectMapper;
        this.httpClient = httpClient;
    }

    /**
     * отправка post запроса к диспетчеру для получения источников данных
     */
    public DispatcherResponseBodyDto sendPost(Object requestBody) throws IOException, InterruptedException {
        Tracer tracer = GlobalOpenTelemetry.getTracer("app-changer");
        Span span = tracer.spanBuilder("POST dispatcher")
                .setSpanKind(SpanKind.CLIENT)
                .setAttribute("http.request.method", "POST")
                .setAttribute("url.full", appConfig.getDispatcherUrl())
                .startSpan();

        try (Scope ignored = span.makeCurrent()) {
            String jsonPayload = objectMapper.writeValueAsString(requestBody);
            String authHeader = appConfig.getDispatcherBasicAuthHeader();

            HttpRequest.Builder requestBuilder = HttpRequest.newBuilder()
                    .uri(URI.create(appConfig.getDispatcherUrl()))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .header("Accept", "application/json");

            if (authHeader != null && !authHeader.isBlank()) {
                // передаем стандартный Authorization и кастомный Basic
                requestBuilder.header("Authorization", authHeader);
                requestBuilder.header("Basic", authHeader);
            }

            // Прокидываем W3C traceparent в app-dispatcher, чтобы связать трейсы.
            TextMapPropagator propagator = GlobalOpenTelemetry.getPropagators().getTextMapPropagator();
            propagator.inject(Context.current(), requestBuilder, TRACE_HEADER_SETTER);

            HttpRequest request = requestBuilder
                    .POST(HttpRequest.BodyPublishers.ofString(jsonPayload, StandardCharsets.UTF_8))
                    .build();

            HttpResponse<String> response = httpClient.send(
                    request,
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)
            );
            span.setAttribute("http.response.status_code", response.statusCode());

            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                span.setStatus(StatusCode.ERROR, "HTTP " + response.statusCode());
                throw new IOException("Dispatcher returned HTTP " + response.statusCode() + ": " + response.body());
            }

            DispatcherResponseBodyDto result = objectMapper.readValue(response.body(), DispatcherResponseBodyDto.class);
            countLookup(result);
            List<Meter> meters = meterRegistry.getMeters();
            return result;
        } catch (IOException | InterruptedException | RuntimeException e) {
            span.recordException(e);
            span.setStatus(StatusCode.ERROR, e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName());
            throw e;
        } finally {
            span.end();
        }
    }

    /**
     * учитывает, вернул ли диспетчер хотя бы один маршрут (тег {@code found}).
     */
    private void countLookup(DispatcherResponseBodyDto response) {
        boolean found = response != null
                && response.data() != null
                && response.data().datasource() != null
                && response.data().datasource().stream()
                        .anyMatch(ds -> ds != null
                                && ds.account() != null
                                && !ds.account().isEmpty()
                                && ds.jdbcUrl() != null
                                && !ds.jdbcUrl().isBlank());

        meterRegistry.counter(LOOKUP_METRIC, "found", Boolean.toString(found)).increment();
    }
}
