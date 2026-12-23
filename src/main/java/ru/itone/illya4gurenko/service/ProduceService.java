package ru.itone.illya4gurenko.service;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.itone.illya4gurenko.dao.IoMsgsDao;
import ru.itone.illya4gurenko.dao.TransDao;
import ru.itone.illya4gurenko.entity.AppChangerTrans;

import java.time.ZonedDateTime;

/**
 * Сервис отправки сформированных ответов из базы данных в выходной топик Kafka.
 */
@ApplicationScoped
public class ProduceService {
    private static final Logger log = LoggerFactory.getLogger(ProduceService.class);

    @Inject
    TransDao transDao;

    @Inject
    IoMsgsDao ioMsgsDao;

    @ConfigProperty(name = "app-changer.node-id", defaultValue = "162")
    String nodeId;

    /**
     * Захватывает следующую готовую транзакцию и отправляет ответ в выходной топик Kafka.
     */
    @Transactional
    public boolean dispatchNext(KafkaProducer<String, String> producer, String topicOut) {
        AppChangerTrans trans = transDao.acquireNextForSending();
        if (trans == null) {
            return false;
        }

        sendAndFinalize(trans, producer, topicOut);
        return true;
    }

    /**
     * Отправляет ответ по переданной транзакции в Kafka и финализирует ее статус.
     */
    @Transactional
    public void dispatchTransaction(AppChangerTrans trans, KafkaProducer<String, String> producer, String topicOut) {
        if (trans == null) {
            return;
        }
        sendAndFinalize(trans, producer, topicOut);
    }

    /**
     * Публикует ответное сообщение в Kafka, сохраняет запись аудита и переводит транзакцию в статус COMPLETED.
     */
    private void sendAndFinalize(AppChangerTrans trans, KafkaProducer<String, String> producer, String topicOut) {
        log.debug("Dispatching response to Kafka: transId={}, requestId={}, topic={}", trans.id, trans.requestId, topicOut);

        try {
            ProducerRecord<String, String> kafkaRecord = new ProducerRecord<>(topicOut, trans.requestId, trans.respData);
            producer.send(kafkaRecord, (metadata, exception) -> {
                if (exception != null) {
                    log.error("Failed to deliver message to Kafka: transId={}", trans.id, exception);
                }
            });

            ioMsgsDao.insertIoMsg(trans.id, trans.protocolType, trans.systemId, "OUT", trans.respData, nodeId);

            trans.status = "COMPLETED";
            trans.updTs = ZonedDateTime.now();

            log.debug("Transaction finalized: transId={}, status=COMPLETED", trans.id);
        } catch (Exception e) {
            log.error("Failed to dispatch response to Kafka: requestId={}", trans.requestId, e);
        }
    }
}
