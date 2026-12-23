package ru.itone.illya4gurenko.dao;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.transaction.Transactional;
import ru.itone.illya4gurenko.dto.IoMsgDto;
import ru.itone.illya4gurenko.entity.AppChangerIoMsg;
import ru.itone.illya4gurenko.entity.AppChangerTrans;

import java.time.ZonedDateTime;

/**
 * Слой доступа к данным аудита входящих и исходящих сообщений.
 */
@ApplicationScoped
public class IoMsgsDao {

    /**
     * Сохраняет запись аудита входящего или исходящего сообщения в базу данных.
     */
    @Transactional
    public void insertIoMsg(Long transId, String protocolType, String msgType, String dir, String msg, String nodeId) {
        AppChangerIoMsg ioMsg = new AppChangerIoMsg();
        ioMsg.transId = transId;
        ioMsg.protocolType = protocolType;
        ioMsg.msgType = msgType;
        ioMsg.dir = dir;
        ioMsg.msg = msg;
        ioMsg.nodeId = nodeId;
        ioMsg.insTs = ZonedDateTime.now();
        ioMsg.persist();
    }

    /**
     * Возвращает последнюю запись аудита сообщений с опциональным фильтром по направлению.
     */
    public IoMsgDto findLatest(String dir) {
        AppChangerIoMsg ioMsg;
        if (dir != null && !dir.isBlank()) {
            ioMsg = AppChangerIoMsg.find("dir = ?1 order by id desc", dir.trim().toUpperCase()).firstResult();
        } else {
            ioMsg = AppChangerIoMsg.find("order by id desc").firstResult();
        }
        return toDto(ioMsg, null);
    }

    /**
     * Находит запись аудита по идентификатору запроса транзакции и направлению сообщения.
     */
    public IoMsgDto findByRequestIdAndDir(String requestId, String dir) {
        if (requestId == null || requestId.isBlank() || dir == null || dir.isBlank()) {
            return null;
        }
        AppChangerTrans trans = AppChangerTrans.find("requestId = ?1 order by id desc", requestId.trim()).firstResult();
        if (trans == null) {
            return null;
        }
        AppChangerIoMsg ioMsg = AppChangerIoMsg.find(
                "transId = ?1 and dir = ?2 order by id desc",
                trans.id,
                dir.trim().toUpperCase()
        ).firstResult();
        return toDto(ioMsg, trans.requestId);
    }

    /**
     * Преобразует сущность аудита сообщения в объект передачи данных с подстановкой идентификатора запроса.
     */
    private IoMsgDto toDto(AppChangerIoMsg ioMsg, String knownRequestId) {
        if (ioMsg == null) {
            return null;
        }
        String requestId = knownRequestId;
        if (requestId == null && ioMsg.transId != null) {
            AppChangerTrans trans = AppChangerTrans.findById(ioMsg.transId);
            if (trans != null) {
                requestId = trans.requestId;
            }
        }
        return new IoMsgDto(
                ioMsg.id,
                ioMsg.transId,
                requestId,
                ioMsg.protocolType,
                ioMsg.msgType,
                ioMsg.dir,
                ioMsg.nodeId,
                ioMsg.insTs
        );
    }
}
