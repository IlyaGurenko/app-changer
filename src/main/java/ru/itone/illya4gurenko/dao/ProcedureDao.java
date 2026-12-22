package ru.itone.illya4gurenko.dao;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.persistence.EntityManager;
import io.micrometer.core.instrument.MeterRegistry;
import org.hibernate.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.itone.illya4gurenko.dto.ProcedureResult;
import ru.itone.illya4gurenko.dto.RequestEventDto;
import ru.itone.illya4gurenko.tracing.KafkaTracePropagation;

import java.math.BigDecimal;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * вызов хранимой процедуры расчета балансов через курсоры
 */
@ApplicationScoped
public class ProcedureDao {
    private static final Logger log = LoggerFactory.getLogger(ProcedureDao.class);

    private static final String CUR_IN_NAME = "cur_in";
    private static final String CUR_OUT_NAME = "cur_out";
    private static final String PROCEDURE_METRIC = "itone_changer_procedure_duration_seconds";

    @Inject
    EntityManager em;

    @Inject
    MeterRegistry meterRegistry;

    /**
     * выполнение процедуры changer_data_account в текущей сессии бд
     */
    public ProcedureResult executeChangerDataAccount(List<RequestEventDto> events) {
        Span span = KafkaTracePropagation.tracer()
                .spanBuilder("db procedure changer_data_account")
                .setAttribute("db.system", "postgresql")
                .setAttribute("db.operation", "changer_data_account")
                .setAttribute("db.route", "default")
                .startSpan();
        long startNanos = System.nanoTime();
        Session session = em.unwrap(Session.class);
        try (Scope spanScope = span.makeCurrent()) {
            try {
                ProcedureResult result = session.doReturningWork(conn -> {
                    try {
                        return executeInternal(conn, events);
                    } catch (SQLException e) {
                        log.error("sql error during procedure execution", e);
                        return new ProcedureResult(1, e.getMessage(), Map.of());
                    }
                });
                recordProcedure(startNanos, "default", result);
                tagSpanResult(span, result);
                return result;
            } catch (RuntimeException e) {
                span.recordException(e);
                span.setStatus(StatusCode.ERROR,
                        e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName());
                recordProcedure(startNanos, "default", null);
                throw e;
            }
        } finally {
            span.end();
        }
    }

    /**
     * выполнение процедуры changer_data_account на переданном динамическом
     * соединении
     */
    public ProcedureResult executeOnConnection(Connection conn, List<RequestEventDto> events) {
        if (events == null || events.isEmpty()) {
            return new ProcedureResult(0, "OK", Map.of());
        }
        Span span = KafkaTracePropagation.tracer()
                .spanBuilder("db procedure changer_data_account")
                .setAttribute("db.system", "postgresql")
                .setAttribute("db.operation", "changer_data_account")
                .setAttribute("db.route", "dynamic")
                .startSpan();
        long startNanos = System.nanoTime();
        boolean manageTx = false;
        try (Scope spanScope = span.makeCurrent()) {
            try {
                if (conn.getAutoCommit()) {
                    conn.setAutoCommit(false);
                    manageTx = true;
                }
            } catch (Exception ignored) {
            }

            try {
                ProcedureResult result = executeInternal(conn, events);
                if (manageTx) {
                    conn.commit();
                }
                recordProcedure(startNanos, "dynamic", result);
                tagSpanResult(span, result);
                return result;
            } catch (SQLException e) {
                span.recordException(e);
                span.setStatus(StatusCode.ERROR,
                        e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName());
                if (manageTx) {
                    try {
                        conn.rollback();
                    } catch (SQLException ignored) {
                    }
                }
                log.error("sql error during procedure execution on custom connection", e);
                recordProcedure(startNanos, "dynamic", null);
                return new ProcedureResult(1, e.getMessage(), Map.of());
            } finally {
                if (manageTx) {
                    try {
                        conn.setAutoCommit(true);
                    } catch (SQLException ignored) {
                    }
                }
            }
        } finally {
            span.end();
        }
    }

    private ProcedureResult executeInternal(Connection conn, List<RequestEventDto> events) throws SQLException {
        if (events == null || events.isEmpty()) {
            return new ProcedureResult(0, null, Map.of());
        }

        openInputCursor(conn, events);

        String callSql = "CALL \"ACC_APP_CHANGER\".changer_data_account(?, ?, ?, ?);";
        int outCode;
        String outMessage;

        try (CallableStatement cs = conn.prepareCall(callSql)) {
            cs.setString(1, CUR_IN_NAME);
            cs.setString(2, CUR_OUT_NAME);
            cs.setInt(3, 0);
            cs.setNull(4, Types.VARCHAR);

            cs.registerOutParameter(2, Types.VARCHAR);
            cs.registerOutParameter(3, Types.INTEGER);
            cs.registerOutParameter(4, Types.VARCHAR);

            cs.execute();

            outCode = cs.getInt(3);
            outMessage = cs.getString(4);
        }

        if (outCode != 0) {
            log.error("procedure returned error code: {}, message: {}", outCode, outMessage);
            return new ProcedureResult(outCode, outMessage, Map.of());
        }

        Map<String, ProcedureResult.CalculatedBalance> balances = new HashMap<>();
        try (Statement fetchStmt = conn.createStatement();
                ResultSet rs = fetchStmt.executeQuery("FETCH ALL FROM \"" + CUR_OUT_NAME + "\";")) {

            while (rs.next()) {
                balances.put(
                        rs.getString("account"),
                        new ProcedureResult.CalculatedBalance(rs.getBigDecimal("oldTbal"),
                                rs.getBigDecimal("newTbal")));
            }
        }

        return new ProcedureResult(0, null, balances);
    }

    private void openInputCursor(Connection conn, List<RequestEventDto> events) throws SQLException {
        StringBuilder sql = new StringBuilder("DECLARE ").append(CUR_IN_NAME).append(" CURSOR FOR VALUES ");
        for (int i = 0; i < events.size(); i++) {
            RequestEventDto event = events.get(i);
            String account = event.systemAccount() != null ? event.systemAccount().replace("'", "''") : "";
            String operation = event.operation() != null ? event.operation().replace("'", "''") : "";
            BigDecimal amount = event.xalfa() != null ? event.xalfa() : BigDecimal.ZERO;
            String currency = event.currency() != null ? event.currency().replace("'", "''") : "";

            sql.append("('").append(account)
                    .append("', '").append(operation)
                    .append("', ").append(amount.toPlainString()).append("::numeric(23,3), '")
                    .append(currency).append("')");

            if (i < events.size() - 1) {
                sql.append(", ");
            }
        }
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql.toString());
        }
    }

    /**
     * проставляет код ответа процедуры в span и отмечает ошибку, если код ненулевой.
     */
    private void tagSpanResult(Span span, ProcedureResult result) {
        int code = result != null ? result.code() : -1;
        span.setAttribute("db.response.code", (long) code);
        if (result != null && result.code() != 0) {
            span.setStatus(StatusCode.ERROR,
                    result.message() != null ? result.message() : "procedure returned code " + result.code());
        }
    }

    /**
     * фиксирует длительность вызова процедуры и результат ({@code success}/{@code error}).
     */
    private void recordProcedure(long startNanos, String db, ProcedureResult result) {
        String outcome = result != null && result.code() == 0 ? "success" : "error";

        meterRegistry.timer(PROCEDURE_METRIC, "db", db, "result", outcome)
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }
}
