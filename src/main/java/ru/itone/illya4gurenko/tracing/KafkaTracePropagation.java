package ru.itone.illya4gurenko.tracing;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.context.propagation.TextMapSetter;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import java.nio.charset.StandardCharsets;

/**
 * Проброс W3C trace-контекста через Kafka-заголовки для кастомных
 * KafkaConsumer/KafkaProducer в app-changer.
 */
public final class KafkaTracePropagation {

    private static final TextMapGetter<Headers> GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Headers carrier) {
            if (carrier == null) {
                return java.util.List.of();
            }
            java.util.List<String> keys = new java.util.ArrayList<>();
            for (Header header : carrier) {
                keys.add(header.key());
            }
            return keys;
        }

        @Override
        public String get(Headers carrier, String key) {
            if (carrier == null || key == null) {
                return null;
            }
            Header header = carrier.lastHeader(key);
            return header == null || header.value() == null
                    ? null
                    : new String(header.value(), StandardCharsets.UTF_8);
        }
    };

    private static final TextMapSetter<Headers> SETTER = (carrier, key, value) -> {
        if (carrier != null && key != null && value != null) {
            carrier.add(key, value.getBytes(StandardCharsets.UTF_8));
        }
    };

    private KafkaTracePropagation() {
    }

    public static Tracer tracer() {
        return GlobalOpenTelemetry.getTracer("app-changer");
    }

    public static Context extract(Headers headers) {
        TextMapPropagator propagator = GlobalOpenTelemetry.getPropagators().getTextMapPropagator();
        return propagator.extract(Context.root(), headers, GETTER);
    }

    public static void inject(Context context, Headers headers) {
        TextMapPropagator propagator = GlobalOpenTelemetry.getPropagators().getTextMapPropagator();
        propagator.inject(context, headers, SETTER);
    }
}
