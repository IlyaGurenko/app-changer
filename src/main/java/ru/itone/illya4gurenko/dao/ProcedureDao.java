package ru.itone.illya4gurenko.dao;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.persistence.EntityManager;
import org.hibernate.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.itone.illya4gurenko.dto.ProcedureResult;
import ru.itone.illya4gurenko.dto.RequestEventDto;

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
 * Слой вызова хранимой процедуры расчета балансов счетов через курсоры базы данных.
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
     * Выполняет хранимую процедуру changer_data_account в текущей Hibernate-сессии базы данных.
     */
    public ProcedureResult executeChangerDataAccount(List<RequestEventDto> events) {
        long startNanos = System.nanoTime();
        Session session = em.unwrap(Session.class);
        try {
            ProcedureResult result = session.doReturningWork(conn -> {
                try {
                    return executeInternal(conn, events);
                } catch (SQLException e) {
                    log.error("SQL error during stored procedure execution on default connection", e);
                    return new ProcedureResult(1, e.getMessage(), Map.of());
                }
            });
            recordProcedure(startNanos, "default", result);
            return result;
        } catch (RuntimeException e) {
            recordProcedure(startNanos, "default", null);
            throw e;
        }
    }

    /**
     * Выполняет хранимую процедуру changer_data_account на переданном динамическом JDBC-соединении.
     */
    public ProcedureResult executeOnConnection(Connection conn, List<RequestEventDto> events) {
        if (events == null || events.isEmpty()) {
            return new ProcedureResult(0, "OK", Map.of());
        }
        long startNanos = System.nanoTime();
        boolean manageTx = false;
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
            return result;
        } catch (SQLException e) {
            if (manageTx) {
                try {
                    conn.rollback();
                } catch (SQLException ignored) {
                }
            }
            log.error("SQL error during stored procedure execution on dynamic connection", e);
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
    }

    /**
     * Открывает входной курсор, вызывает процедуру расчета балансов и вычитывает результаты из выходного курсора.
     */
    private ProcedureResult executeInternal(Connection conn, List<RequestEventDto> events) throws SQLException {
        if (events == null || events.isEmpty()) {
            return new ProcedureResult(0, null, Map.of());
        }

        log.debug("Executing stored procedure: eventsCount={}", events.size());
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
            log.error("Stored procedure returned error: code={}, message={}", outCode, outMessage);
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

    /**
     * Объявляет входной курсор базы данных со списком операций по счетам.
     */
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
     * Записывает в метрики длительность и исход выполнения хранимой процедуры.
     */
    private void recordProcedure(long startNanos, String db, ProcedureResult result) {
        String outcome = result != null && result.code() == 0 ? "success" : "error";

        meterRegistry.timer(PROCEDURE_METRIC, "db", db, "result", outcome)
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }
}
