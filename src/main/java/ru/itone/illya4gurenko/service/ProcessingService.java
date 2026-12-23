package ru.itone.illya4gurenko.service;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.itone.illya4gurenko.client.AppControllerClient;
import ru.itone.illya4gurenko.client.DispatcherClient;
import ru.itone.illya4gurenko.config.AppConfig;
import ru.itone.illya4gurenko.dao.ProcedureDao;
import ru.itone.illya4gurenko.dao.TransDao;
import ru.itone.illya4gurenko.dto.*;
import ru.itone.illya4gurenko.dto.dispatcher.request.DispatcherRequestBodyDto;
import ru.itone.illya4gurenko.dto.dispatcher.request.DispatcherRequestDataDto;
import ru.itone.illya4gurenko.dto.dispatcher.response.DispatcherDatasourceDto;
import ru.itone.illya4gurenko.dto.dispatcher.response.DispatcherResponseBodyDto;
import ru.itone.illya4gurenko.entity.AppChangerTrans;
import ru.itone.illya4gurenko.util.JsonUtils;

import java.sql.Connection;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Сервис бизнес-логики обработки входящих транзакций, маршрутизации счетов и расчета балансов.
 */
@ApplicationScoped
public class ProcessingService {
    private static final Logger log = LoggerFactory.getLogger(ProcessingService.class);

    private static final String REQUESTS_METRIC = "itone_changer_requests_total";
    private static final String OUTCOMES_METRIC = "itone_changer_outcomes_total";

    @Inject
    TransDao transDao;

    @Inject
    ProcedureDao procedureDao;

    @Inject
    AppControllerClient appControllerClient;

    @Inject
    DispatcherClient dispatcherClient;

    @Inject
    DynamicDataSourceService dynamicDataSourceService;

    @Inject
    AppConfig appConfig;

    @Inject
    MeterRegistry meterRegistry;

    /**
     * Захватывает следующую ожидающую транзакцию из базы данных и запускает ее обработку.
     */
    @Transactional
    public boolean processNext() {
        AppChangerTrans trans = transDao.acquireNextForProcessing();
        if (trans == null) {
            return false;
        }

        executeBusinessLogic(trans);
        return true;
    }

    /**
     * Выполняет полный цикл обработки транзакции: валидацию счетов, запрос маршрутизации, вызов процедуры и сохранение ответа.
     */
    private void executeBusinessLogic(AppChangerTrans trans) {
        log.debug("Processing transaction: transId={}, requestId={}", trans.id, trans.requestId);

        try {
            if (trans.reqData == null || trans.reqData.isBlank()) {
                markFailed(trans, "empty req_data");
                return;
            }

            RequestKafkaDto requestDto = JsonUtils.fromJson(trans.reqData, RequestKafkaDto.class);

            // Первичная валидация корректности счетов контроллером
            if (!appControllerClient.checkAndRouteAccounts(requestDto.events())) {
                failTransaction(trans, requestDto, "app_controller routing rejected accounts");
                return;
            }

            // Получение маппинга счет -> jdbc_url от app-dispatcher или через локальный fallback
            boolean dispatcherEnabled = appConfig == null || appConfig.isDispatcherEnabled();
            Map<String, String> routing;
            if (dispatcherEnabled) {
                try {
                    routing = resolveAccountRouting(trans.requestId, requestDto.events());
                } catch (Exception e) {
                    log.error("Failed to query app-dispatcher: requestId={}", trans.requestId, e);
                    failTransaction(trans, requestDto, "app_dispatcher call failed: " + e.getMessage());
                    return;
                }
            } else {
                log.debug("App-dispatcher is disabled, routing accounts directly to default datasource");
                routing = resolveDefaultRouting(requestDto.events());
            }

            // Обработка событий: проверка пустых URL, доступности БД и вызов процедуры
            List<ResponseEventDto> responseEvents = processAllEvents(requestDto.events(), routing);

            // Формирование и сохранение ответа для отправки в Kafka
            saveReadyResponse(trans, requestDto, responseEvents);

        } catch (Exception e) {
            log.error("Error during business processing: transId={}", trans.id, e);
            markFailed(trans, e.getMessage());
        }
    }

    /**
     * Запрашивает источники данных у сервиса app-dispatcher и строит карту соответствия счетов их JDBC URL.
     */
    private Map<String, String> resolveAccountRouting(String requestId, List<RequestEventDto> events) throws Exception {
        List<String> distinctAccounts = events.stream()
                .map(RequestEventDto::systemAccount)
                .filter(acc -> acc != null && !acc.isBlank())
                .distinct()
                .toList();

        DispatcherRequestBodyDto request = new DispatcherRequestBodyDto(
                new DispatcherRequestDataDto("APP_CHANGER", requestId, distinctAccounts),
                "Success",
                null
        );

        DispatcherResponseBodyDto response = dispatcherClient.sendPost(request);

        Map<String, String> routingMap = new HashMap<>();
        if (response != null && response.data() != null && response.data().datasource() != null) {
            for (DispatcherDatasourceDto ds : response.data().datasource()) {
                String url = ds.jdbcUrl();
                if (ds.account() != null) {
                    for (String acc : ds.account()) {
                        if (acc != null) {
                            routingMap.put(acc.trim(), url != null ? url.trim() : null);
                        }
                    }
                }
            }
        }
        return routingMap;
    }

    /**
     * Строит карту маршрутизации всех счетов на основную базу данных при отключенном сервисе app-dispatcher.
     */
    private Map<String, String> resolveDefaultRouting(List<RequestEventDto> events) {
        String defaultUrl = appConfig != null ? appConfig.getDefaultJdbcUrl() : null;
        Map<String, String> routingMap = new HashMap<>();
        if (events != null) {
            for (RequestEventDto ev : events) {
                if (ev.systemAccount() != null && !ev.systemAccount().isBlank()) {
                    routingMap.put(ev.systemAccount().trim(), defaultUrl);
                }
            }
        }
        return routingMap;
    }

    /**
     * Группирует события по целевым базам данных, обрабатывает каждую группу и возвращает результаты в исходном порядке.
     */
    private List<ResponseEventDto> processAllEvents(List<RequestEventDto> events, Map<String, String> routing) {
        Map<String, ResponseEventDto> eventResultsById = new HashMap<>();
        Map<String, List<RequestEventDto>> eventsByValidUrl = new HashMap<>();

        // Разделение событий: пустые URL бракуем сразу, валидные группируем по БД
        for (RequestEventDto event : events) {
            String account = event.systemAccount() != null ? event.systemAccount().trim() : null;
            String jdbcUrl = account != null ? routing.get(account) : null;

            if (jdbcUrl == null || jdbcUrl.isBlank() || "null".equalsIgnoreCase(jdbcUrl)) {
                log.warn("Empty or null JDBC URL for account: account={}", account);
                eventResultsById.put(event.id(), new ResponseEventDto(
                        event.systemAccount(),
                        event.id(),
                        "ERROR",
                        null,
                        new ErrorDto("EMPTY_JDBC_URL", "JDBC_URL is empty for account: " + account)
                ));
            } else {
                eventsByValidUrl.computeIfAbsent(jdbcUrl, k -> new ArrayList<>()).add(event);
            }
        }

        // Выполнение процедуры для каждой группы баз данных
        for (Map.Entry<String, List<RequestEventDto>> entry : eventsByValidUrl.entrySet()) {
            executeOnDb(entry.getKey(), entry.getValue(), eventResultsById);
        }

        // Сборка итогового списка с сохранением исходного порядка
        List<ResponseEventDto> orderedResults = new ArrayList<>(events.size());
        for (RequestEventDto orig : events) {
            ResponseEventDto res = eventResultsById.get(orig.id());
            if (res != null) {
                orderedResults.add(res);
            }
        }
        return orderedResults;
    }

    /**
     * Подключается к указанной базе данных, вызывает хранимую процедуру для группы событий и сохраняет результаты.
     */
    private void executeOnDb(String jdbcUrl, List<RequestEventDto> eventsForDb, Map<String, ResponseEventDto> results) {
        try (Connection conn = dynamicDataSourceService.getConnection(jdbcUrl)) {
            ProcedureResult procResult = procedureDao.executeOnConnection(conn, eventsForDb);

            if (procResult.code() == 0) {
                for (RequestEventDto ev : eventsForDb) {
                    ProcedureResult.CalculatedBalance bal = procResult.balancesByAccount().get(ev.systemAccount());
                    AccountBalanceDto balanceDto = bal != null
                            ? new AccountBalanceDto(bal.oldTbal(), bal.newTbal(), ev.operation())
                            : null;
                    results.put(ev.id(), new ResponseEventDto(
                            ev.systemAccount(),
                            ev.id(),
                            "SUCCESS",
                            balanceDto,
                            null
                    ));
                }
            } else {
                log.error("Stored procedure failed on datasource: jdbcUrl={}, code={}, message={}",
                        jdbcUrl, procResult.code(), procResult.message());
                for (RequestEventDto ev : eventsForDb) {
                    results.put(ev.id(), new ResponseEventDto(
                            ev.systemAccount(),
                            ev.id(),
                            "ERROR",
                            null,
                            new ErrorDto(String.valueOf(procResult.code()), procResult.message())
                    ));
                }
            }
        } catch (Exception e) {
            // Ошибка подключения или несуществующая база данных по ТЗ
            log.error("Failed to connect or execute procedure on datasource: jdbcUrl={}", jdbcUrl, e);
            for (RequestEventDto ev : eventsForDb) {
                results.put(ev.id(), new ResponseEventDto(
                        ev.systemAccount(),
                        ev.id(),
                        "ERROR",
                        null,
                        new ErrorDto("DB_UNREACHABLE", "Cannot connect to database: " + jdbcUrl)
                ));
            }
        }
    }

    /**
     * Формирует итоговый JSON-ответ, сохраняет его в транзакцию и переводит запись в статус READY_TO_SEND.
     */
    private void saveReadyResponse(AppChangerTrans trans, RequestKafkaDto requestDto, List<ResponseEventDto> responseEvents) {
        boolean anySuccess = responseEvents.stream().anyMatch(e -> "SUCCESS".equalsIgnoreCase(e.status()));
        boolean allSuccess = responseEvents.stream().allMatch(e -> "SUCCESS".equalsIgnoreCase(e.status()));

        ResponseKafkaDto responseDto = new ResponseKafkaDto(
                System.currentTimeMillis(),
                "SMART",
                trans.requestId,
                requestDto.eventType() != null ? requestDto.eventType() : "BALANCE",
                requestDto.entityType() != null ? requestDto.entityType() : "ACCOUNT",
                "SUCCESS",
                null,
                responseEvents
        );

        trans.respData = JsonUtils.toJson(responseDto);
        trans.status = "READY_TO_SEND";
        trans.respCode = "0";
        trans.respDesc = allSuccess ? "SUCCESS" : (anySuccess ? "PARTIAL_SUCCESS" : "ALL_EVENTS_ERROR");
        trans.updTs = ZonedDateTime.now();

        log.debug("Transaction processed: transId={}, status=READY_TO_SEND, desc={}", trans.id, trans.respDesc);
        countRequest("success");
        countOutcome(allSuccess ? "success" : "error");
    }

    /**
     * Формирует ответ с ошибкой маршрутизации и переводит транзакцию в статус READY_TO_SEND.
     */
    private void failTransaction(AppChangerTrans trans, RequestKafkaDto requestDto, String errorMsg) {
        String safeErrorMsg = truncate(errorMsg, 255);
        ResponseKafkaDto errorResponse = new ResponseKafkaDto(
                System.currentTimeMillis(),
                "SMART",
                trans.requestId,
                requestDto.eventType(),
                requestDto.entityType(),
                "ERROR",
                new ErrorDto("ROUTING_ERR", safeErrorMsg),
                null
        );
        trans.respData = JsonUtils.toJson(errorResponse);
        trans.status = "READY_TO_SEND";
        trans.respCode = "ROUTING_ERR";
        trans.respDesc = safeErrorMsg;
        trans.updTs = ZonedDateTime.now();
        countRequest("routing_error");
        countOutcome("error");
    }

    /**
     * Переводит транзакцию в статус ошибки обработки PROCESSING_ERROR и обновляет метрики.
     */
    private void markFailed(AppChangerTrans trans, String errorMsg) {
        trans.status = "PROCESSING_ERROR";
        trans.respDesc = truncate(errorMsg, 255);
        trans.updTs = ZonedDateTime.now();
        countRequest("processing_error");
        countOutcome("error");
    }

    /**
     * Увеличивает счетчик обработанных Kafka-запросов по категории результата.
     */
    private void countRequest(String result) {
        meterRegistry.counter(REQUESTS_METRIC, "result", result).increment();
    }

    /**
     * Увеличивает счетчик итоговых исходов обработки с учетом ошибок отдельных событий.
     */
    private void countOutcome(String status) {
        meterRegistry.counter(OUTCOMES_METRIC, "status", status).increment();
    }

    /**
     * Обрезает строку до заданной максимальной длины.
     */
    private static String truncate(String str, int maxLen) {
        if (str == null) return null;
        return str.length() > maxLen ? str.substring(0, maxLen) : str;
    }

    /**
     * Запускает обработку переданной сущности транзакции в рамках транзакции базы данных.
     */
    @Transactional
    public void processTransaction(AppChangerTrans trans) {
        if (trans == null) {
            return;
        }
        executeBusinessLogic(trans);
    }

    /**
     * Находит транзакцию по идентификатору и запускает ее обработку.
     */
    @Transactional
    public void processTransaction(Long transId) {
        AppChangerTrans trans = transDao.findById(transId);
        if (trans == null) {
            return;
        }
        executeBusinessLogic(trans);
    }
}
