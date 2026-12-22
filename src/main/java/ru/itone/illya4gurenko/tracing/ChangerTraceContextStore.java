package ru.itone.illya4gurenko.tracing;

import io.opentelemetry.context.Context;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Хранит trace-контекст транзакции между асинхронными воркерами app-changer:
 * consume-воркер сохраняет контекст по id вставленной транзакции,
 * processing-воркер продолжает трейс, а produce-воркер создаёт дочерний producer-span.
 * Записи старше TTL удаляются, чтобы не накапливать память для незавершённых транзакций.
 */
public final class ChangerTraceContextStore {

    private static final long TTL_NANOS = TimeUnit.MINUTES.toNanos(30);
    private static final int CLEANUP_THRESHOLD = 5000;
    private static final Map<Long, Entry> CONTEXTS = new ConcurrentHashMap<>();

    private ChangerTraceContextStore() {
    }

    public static void put(Long transId, Context context) {
        if (transId == null || context == null) {
            return;
        }
        if (CONTEXTS.size() > CLEANUP_THRESHOLD) {
            cleanupExpired();
        }
        CONTEXTS.put(transId, new Entry(context, System.nanoTime()));
    }

    public static Context get(Long transId) {
        if (transId == null) {
            return null;
        }
        Entry entry = CONTEXTS.get(transId);
        return entry == null ? null : entry.context();
    }

    public static Context remove(Long transId) {
        if (transId == null) {
            return null;
        }
        Entry entry = CONTEXTS.remove(transId);
        return entry == null ? null : entry.context();
    }

    private static void cleanupExpired() {
        long now = System.nanoTime();
        CONTEXTS.entrySet().removeIf(entry -> now - entry.getValue().createdAtNanos() > TTL_NANOS);
    }

    private record Entry(Context context, long createdAtNanos) {
    }
}
