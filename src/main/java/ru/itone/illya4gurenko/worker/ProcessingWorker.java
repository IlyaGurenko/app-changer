package ru.itone.illya4gurenko.worker;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.itone.illya4gurenko.service.ProcessingService;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Фоновый воркер последовательной обработки входящих транзакций из базы данных.
 */
@ApplicationScoped
public class ProcessingWorker implements Runnable {
    private static final Logger log = LoggerFactory.getLogger(ProcessingWorker.class);

    @Inject
    ProcessingService processingService;

    private final AtomicBoolean isRunning = new AtomicBoolean(true);

    /**
     * Выполняет цикл выборки и обработки ожидающих транзакций до остановки воркера.
     */
    @Override
    public void run() {
        log.info("Starting processing worker");

        while (isRunning.get()) {
            try {
                boolean processed = processingService.processNext();

                if (!processed) {
                    Thread.sleep(20);
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Error in processing worker loop", e);
                try {
                    Thread.sleep(200);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        log.info("Processing worker terminated");
    }

    /**
     * Сигнализирует воркеру обработки о необходимости завершения работы.
     */
    public void stop() {
        isRunning.set(false);
    }
}
