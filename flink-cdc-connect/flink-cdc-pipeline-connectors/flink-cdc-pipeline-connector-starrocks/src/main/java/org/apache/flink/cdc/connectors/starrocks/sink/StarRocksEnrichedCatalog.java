/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.connectors.starrocks.sink;

import org.apache.flink.cdc.common.annotation.VisibleForTesting;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.StringUtils;

import com.starrocks.connector.flink.catalog.StarRocksCatalog;
import com.starrocks.connector.flink.catalog.StarRocksCatalogException;
import com.starrocks.connector.flink.catalog.StarRocksColumn;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.flink.cdc.connectors.starrocks.sink.utils.StarRocksEscapingUtils.escape;

/** An enriched {@code StarRocksCatalog} with more schema evolution abilities. */
public class StarRocksEnrichedCatalog extends StarRocksCatalog {
    public StarRocksEnrichedCatalog(String jdbcUrl, String username, String password) {
        super(jdbcUrl, username, password);
    }

    private static final Logger LOG = LoggerFactory.getLogger(StarRocksEnrichedCatalog.class);
    private static final int MAX_PREPARE_RETRIES = 2;
    private static final long PREPARE_RETRY_DELAY_MS = 200L;
    private static final int MAX_POLL_RETRIES = 3;
    private static final int MAX_ALTER_JOB_ROWS = 128;

    public void truncateTable(String databaseName, String tableName)
            throws StarRocksCatalogException {
        checkTableArgument(databaseName, tableName);
        String alterSql = this.buildTruncateTableSql(databaseName, tableName);
        try {
            // TRUNCATE TABLE is not regarded as a column-based schema change for StarRocks, so
            // there's no need to check the evolution state.
            executeUpdateStatement(alterSql);
        } catch (Exception e) {
            LOG.error(
                    "Failed to truncate table `{}`.`{}`. SQL executed: {}",
                    databaseName,
                    tableName,
                    alterSql);
            throw new StarRocksCatalogException(
                    String.format("Failed to truncate table `%s`.`%s`.", databaseName, tableName),
                    e);
        }
    }

    public void dropTable(String databaseName, String tableName) throws StarRocksCatalogException {
        checkTableArgument(databaseName, tableName);
        String alterSql = this.buildDropTableSql(databaseName, tableName);
        try {
            // like TRUNCATE TABLE, DROP TABLE isn't a column-affecting operation and `executeAlter`
            // method isn't appropriate.
            executeUpdateStatement(alterSql);
        } catch (Exception e) {
            LOG.error(
                    "Failed to drop table `{}`.`{}`. SQL executed: {}",
                    databaseName,
                    tableName,
                    alterSql);
            throw new StarRocksCatalogException(
                    String.format("Failed to drop table `%s`.`%s`.", databaseName, tableName), e);
        }
    }

    public void renameColumn(
            String databaseName, String tableName, String oldColumnName, String newColumnName)
            throws StarRocksCatalogException {
        checkTableArgument(databaseName, tableName);
        Preconditions.checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(oldColumnName),
                "old column name cannot be null or empty.");
        Preconditions.checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(newColumnName),
                "new column name cannot be null or empty.");
        String alterSql =
                this.buildRenameColumnSql(databaseName, tableName, oldColumnName, newColumnName);
        try {
            executeUpdateStatement(alterSql);
        } catch (Exception e) {
            LOG.error(
                    "Failed to alter table `{}`.`{}` rename column {} to {}. SQL executed: {}",
                    databaseName,
                    tableName,
                    oldColumnName,
                    newColumnName,
                    alterSql);
            throw new StarRocksCatalogException(
                    String.format(
                            "Failed to alter table `%s`.`%s` rename column %s to %s.",
                            databaseName, tableName, oldColumnName, newColumnName),
                    e);
        }
    }

    public void alterColumnTypes(
            String databaseName,
            String tableName,
            List<StarRocksColumn> columns,
            long timeoutSecond)
            throws StarRocksCatalogException {
        checkTableArgument(databaseName, tableName);
        Preconditions.checkArgument(
                columns != null && !columns.isEmpty(), "columns cannot be empty.");
        Preconditions.checkArgument(
                timeoutSecond > 0, "Timeout must be positive, but actually is %s", timeoutSecond);
        for (StarRocksColumn column : columns) {
            Preconditions.checkArgument(
                    !StringUtils.isNullOrWhitespaceOnly(column.getColumnName()),
                    "column name cannot be null or empty.");
        }

        long startTimeMillis = System.currentTimeMillis();
        Optional<PreparedAlter> prepared =
                prepareAlterWithRetry(databaseName, tableName, columns, timeoutSecond);
        if (prepared.isEmpty()) {
            return;
        }
        PreparedAlter alter = prepared.get();
        String alterSql = alter.sql;
        try {
            executeUpdateStatement(alterSql);
            waitUntilAlterFinished(
                    databaseName, tableName, alter.baselineJobId, alter.targets, timeoutSecond);
            LOG.info(
                    "Success to alter table {}.{} modify column type, duration: {}ms, sql: {}",
                    databaseName,
                    tableName,
                    System.currentTimeMillis() - startTimeMillis,
                    alterSql);
        } catch (StarRocksCatalogException e) {
            LOG.error(
                    "Failed to alter table {}.{} modify column type, sql: {}",
                    databaseName,
                    tableName,
                    alterSql,
                    e);
            throw e;
        } catch (Exception e) {
            LOG.error(
                    "Failed to alter table {}.{} modify column type, sql: {}",
                    databaseName,
                    tableName,
                    alterSql,
                    e);
            throw new StarRocksCatalogException(
                    String.format(
                            "Failed to alter table %s.%s modify column type",
                            databaseName, tableName),
                    e);
        }
    }

    private Optional<PreparedAlter> prepareAlterWithRetry(
            String databaseName,
            String tableName,
            List<StarRocksColumn> columns,
            long timeoutSecond) {
        for (int attempt = 0; ; attempt++) {
            try {
                return prepareAlter(databaseName, tableName, columns, timeoutSecond);
            } catch (RuntimeException e) {
                SQLException failure =
                        ExceptionUtils.findThrowable(e, SQLException.class).orElse(null);
                if (failure == null || !isRetryable(failure) || attempt >= MAX_PREPARE_RETRIES) {
                    throw e;
                }
                LOG.warn(
                        "Failed to prepare alter for {}.{}, retry {}",
                        databaseName,
                        tableName,
                        attempt + 1,
                        e);
                try {
                    sleepNanos(TimeUnit.MILLISECONDS.toNanos(PREPARE_RETRY_DELAY_MS));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new StarRocksCatalogException(
                            String.format(
                                    "Interrupted while preparing alter for `%s`.`%s`.",
                                    databaseName, tableName),
                            interrupted);
                }
            }
        }
    }

    private Optional<PreparedAlter> prepareAlter(
            String databaseName,
            String tableName,
            List<StarRocksColumn> columns,
            long timeoutSecond) {
        Map<String, ExistingColumnAttributes> existingAttributes =
                loadColumnAttributes(databaseName, tableName);
        List<StarRocksColumn> targets = new ArrayList<>();
        List<String> columnStmts = new ArrayList<>();
        for (StarRocksColumn column : columns) {
            ExistingColumnAttributes existing =
                    existingAttributes.get(normalizeColumnName(column.getColumnName()));
            if (existing == null) {
                throw new StarRocksCatalogException(
                        String.format(
                                "Column `%s`.`%s`.`%s` does not exist.",
                                databaseName, tableName, column.getColumnName()));
            }
            StarRocksColumn target = restoreExistingAttributes(column, existing);
            targets.add(target);
            if (!existing.differencesFrom(target).isEmpty()) {
                columnStmts.add(buildColumnStmt(target));
            }
        }
        if (columnStmts.isEmpty()) {
            return Optional.empty();
        }
        String sql = buildAlterColumnTypeSql(databaseName, tableName, columnStmts, timeoutSecond);
        return Optional.of(
                new PreparedAlter(sql, getLatestAlterJobId(databaseName, tableName), targets));
    }

    private static final class PreparedAlter {
        private final String sql;
        private final long baselineJobId;
        private final List<StarRocksColumn> targets;

        private PreparedAlter(String sql, long baselineJobId, List<StarRocksColumn> targets) {
            this.sql = sql;
            this.baselineJobId = baselineJobId;
            this.targets = targets;
        }
    }

    private String buildTruncateTableSql(String databaseName, String tableName) {
        return String.format("TRUNCATE TABLE `%s`.`%s`;", databaseName, tableName);
    }

    private String buildDropTableSql(String databaseName, String tableName) {
        return String.format("DROP TABLE `%s`.`%s`;", databaseName, tableName);
    }

    private String buildRenameColumnSql(
            String databaseName, String tableName, String oldColumnName, String newColumnName) {
        return String.format(
                "ALTER TABLE `%s`.`%s` RENAME COLUMN %s TO %s;",
                databaseName, tableName, oldColumnName, newColumnName);
    }

    private String buildAlterColumnTypeSql(
            String databaseName, String tableName, List<String> columnStmts, long timeoutSecond) {
        String columnsStmt =
                columnStmts.stream()
                        .map(stmt -> "MODIFY COLUMN " + stmt)
                        .collect(Collectors.joining(", "));
        return String.format(
                "ALTER TABLE `%s`.`%s` %s PROPERTIES (\"timeout\" = \"%s\")",
                databaseName, tableName, columnsStmt, timeoutSecond);
    }

    @VisibleForTesting
    void executeUpdateStatement(String sql) throws StarRocksCatalogException {
        try {
            Method m =
                    StarRocksCatalog.class.getDeclaredMethod(
                            "executeUpdateStatement", String.class);
            m.setAccessible(true);
            m.invoke(this, sql);
        } catch (InvocationTargetException | NoSuchMethodException | IllegalAccessException e) {
            throw new RuntimeException(e);
        }
    }

    private long getLatestAlterJobId(String databaseName, String tableName) {
        try {
            Map<Long, AlterJob> latest = getAlterJobs(databaseName, tableName, null).jobs;
            return latest.isEmpty() ? -1L : latest.keySet().iterator().next();
        } catch (SQLException | RuntimeException e) {
            throw new StarRocksCatalogException(
                    String.format(
                            "Failed to get alter job baseline for `%s`.`%s`.",
                            databaseName, tableName),
                    e);
        }
    }

    @VisibleForTesting
    void waitUntilAlterFinished(
            String databaseName,
            String tableName,
            long baselineJobId,
            List<StarRocksColumn> targets,
            long timeoutSecond)
            throws StarRocksCatalogException {
        long startNanos = nanoTime();
        long timeoutNanos = TimeUnit.SECONDS.toNanos(timeoutSecond);
        int retries = 0;
        Long trackedJobId = null;
        boolean sawTrackedJobActive = false;
        boolean attributionAmbiguous = false;
        Map<Long, AlterJob> jobs = Collections.emptyMap();
        List<String> mismatches = Collections.emptyList();
        while (true) {
            SQLException pollFailure = null;
            try {
                AlterJobSnapshot snapshot = getAlterJobs(databaseName, tableName, baselineJobId);
                jobs = snapshot.jobs;
                attributionAmbiguous |=
                        snapshot.mayHaveMoreJobs
                                || jobs.size() > 1
                                || (trackedJobId != null
                                        && !jobs.isEmpty()
                                        && !jobs.containsKey(trackedJobId));
                if (!attributionAmbiguous && trackedJobId == null && jobs.size() == 1) {
                    trackedJobId = jobs.keySet().iterator().next();
                }
                AlterJob tracked = trackedJobId == null ? null : jobs.get(trackedJobId);
                sawTrackedJobActive |= tracked != null && !tracked.isTerminal();
                if (tracked == null
                        || tracked.isTerminal()
                        || attributionAmbiguous
                        || nanoTime() - startNanos >= timeoutNanos) {
                    mismatches = findMismatchedColumns(databaseName, tableName, targets);
                    if (mismatches.isEmpty()) {
                        return;
                    }
                    if (!attributionAmbiguous
                            && sawTrackedJobActive
                            && tracked != null
                            && tracked.isCancelled()) {
                        throw new StarRocksCatalogException(
                                String.format(
                                        "Alter job is cancelled for `%s`.`%s`, %s, mismatched columns: %s",
                                        databaseName, tableName, tracked, mismatches));
                    }
                }
                retries = 0;
            } catch (SQLException e) {
                pollFailure = e;
            } catch (RuntimeException e) {
                pollFailure =
                        ExceptionUtils.findThrowable(e, SQLException.class).orElseThrow(() -> e);
            }
            if (pollFailure != null) {
                if (!isRetryable(pollFailure) || retries >= MAX_POLL_RETRIES) {
                    throw new StarRocksCatalogException(
                            String.format(
                                    "Failed to get alter job state for `%s`.`%s`",
                                    databaseName, tableName),
                            pollFailure);
                }
                retries++;
                LOG.warn(
                        "Failed to poll schema change for {}.{}, retry {}",
                        databaseName,
                        tableName,
                        retries,
                        pollFailure);
            }

            long remainingNanos = timeoutNanos - (nanoTime() - startNanos);
            if (remainingNanos <= 0) {
                throw new StarRocksCatalogException(
                        String.format(
                                "Alter job for `%s`.`%s` does not finish before timeout (%s seconds). %s%s "
                                        + "Baseline jobId=%s, tracked jobId=%s, last seen jobs=%s, "
                                        + "last observed column differences=%s",
                                databaseName,
                                tableName,
                                timeoutSecond,
                                describeJobCandidates(jobs),
                                pollFailure == null ? "" : " The final poll failed.",
                                baselineJobId,
                                trackedJobId,
                                jobs.values(),
                                mismatches.isEmpty() ? "not verified" : mismatches),
                        pollFailure);
            }
            try {
                sleepNanos(
                        Math.min(
                                remainingNanos,
                                TimeUnit.MILLISECONDS.toNanos(getAlterJobPollIntervalMs())));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new StarRocksCatalogException(
                        String.format(
                                "Interrupted while waiting for alter job of `%s`.`%s`",
                                databaseName, tableName),
                        e);
            }
        }
    }

    private static String describeJobCandidates(Map<Long, AlterJob> jobs) {
        if (jobs.isEmpty()) {
            return "No newer alter job was visible.";
        }
        if (jobs.values().stream().anyMatch(AlterJob::isCancelled)) {
            return "A cancelled candidate was visible, but the cancellation could not be attributed to this ALTER.";
        }
        if (jobs.values().stream().anyMatch(AlterJob::isFinished)) {
            return "A finished candidate was visible, but the target column definitions were not confirmed.";
        }
        return "Only non-terminal candidate jobs were visible.";
    }

    private static boolean isRetryable(SQLException failure) {
        String sqlState = failure.getSQLState();
        return failure instanceof SQLTransientException
                || failure instanceof SQLRecoverableException
                || (sqlState != null && sqlState.startsWith("08"));
    }

    private List<String> findMismatchedColumns(
            String databaseName, String tableName, List<StarRocksColumn> targets) {
        Map<String, ExistingColumnAttributes> actual =
                loadColumnAttributes(databaseName, tableName);
        List<String> mismatches = new ArrayList<>();
        for (StarRocksColumn target : targets) {
            ExistingColumnAttributes column =
                    actual.get(normalizeColumnName(target.getColumnName()));
            if (column == null) {
                mismatches.add(target.getColumnName() + ": column not found");
            } else {
                List<String> differences = column.differencesFrom(target);
                if (!differences.isEmpty()) {
                    mismatches.add(target.getColumnName() + ": " + String.join(", ", differences));
                }
            }
        }
        return mismatches;
    }

    @VisibleForTesting
    long nanoTime() {
        return System.nanoTime();
    }

    @VisibleForTesting
    void sleepNanos(long nanos) throws InterruptedException {
        TimeUnit.NANOSECONDS.sleep(nanos);
    }

    @VisibleForTesting
    long getAlterJobPollIntervalMs() {
        return 3000L;
    }

    @VisibleForTesting
    AlterJobSnapshot getAlterJobs(
            String databaseName, String tableName, @Nullable Long baselineJobId)
            throws SQLException {
        int limit = baselineJobId == null ? 1 : MAX_ALTER_JOB_ROWS;
        String showAlterSql =
                String.format(
                        Locale.ROOT,
                        "SHOW ALTER TABLE COLUMN FROM `%s` WHERE TableName = '%s' ORDER BY JobId DESC LIMIT %d",
                        databaseName,
                        tableName,
                        limit);
        Map<Long, AlterJob> jobs = new LinkedHashMap<>();
        int newRows = 0;
        try (Connection connection = getConnection();
                PreparedStatement statement = connection.prepareStatement(showAlterSql);
                ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                long jobId = resultSet.getLong("JobId");
                if (baselineJobId != null && jobId <= baselineJobId) {
                    break;
                }
                newRows++;
                jobs.putIfAbsent(
                        jobId,
                        new AlterJob(
                                jobId, resultSet.getString("State"), resultSet.getString("Msg")));
            }
        }
        return new AlterJobSnapshot(jobs, baselineJobId != null && newRows == limit);
    }

    @VisibleForTesting
    static final class AlterJobSnapshot {
        private final Map<Long, AlterJob> jobs;
        private final boolean mayHaveMoreJobs;

        AlterJobSnapshot(Map<Long, AlterJob> jobs, boolean mayHaveMoreJobs) {
            this.jobs = jobs;
            this.mayHaveMoreJobs = mayHaveMoreJobs;
        }
    }

    @VisibleForTesting
    static final class AlterJob {
        private final long jobId;
        private final String state;
        private final String message;

        AlterJob(long jobId, String state, String message) {
            this.jobId = jobId;
            this.state = state;
            this.message = message;
        }

        boolean isCancelled() {
            return "CANCELLED".equalsIgnoreCase(state);
        }

        boolean isFinished() {
            return "FINISHED".equalsIgnoreCase(state);
        }

        boolean isTerminal() {
            return isCancelled() || isFinished();
        }

        @Override
        public String toString() {
            return String.format("jobId=%s, state=%s, msg=%s", jobId, state, message);
        }
    }

    @VisibleForTesting
    Map<String, ExistingColumnAttributes> loadColumnAttributes(
            String databaseName, String tableName) throws StarRocksCatalogException {
        String querySql =
                "SELECT `COLUMN_NAME`, `DATA_TYPE`, `COLUMN_TYPE`, `IS_NULLABLE`, "
                        + "`COLUMN_DEFAULT`, `COLUMN_COMMENT` "
                        + "FROM `information_schema`.`COLUMNS` "
                        + "WHERE `TABLE_SCHEMA`=? AND `TABLE_NAME`=?";
        Map<String, ExistingColumnAttributes> attributes = new HashMap<>();
        try (Connection connection = getConnection();
                PreparedStatement statement = connection.prepareStatement(querySql)) {
            statement.setObject(1, databaseName);
            statement.setObject(2, tableName);
            try (ResultSet resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    String columnName = resultSet.getString("COLUMN_NAME");
                    attributes.put(
                            normalizeColumnName(columnName),
                            new ExistingColumnAttributes(
                                    normalizeColumnType(
                                            resultSet.getString("DATA_TYPE"),
                                            resultSet.getString("COLUMN_TYPE")),
                                    "YES".equalsIgnoreCase(resultSet.getString("IS_NULLABLE")),
                                    Optional.ofNullable(resultSet.getString("COLUMN_DEFAULT")),
                                    Optional.ofNullable(resultSet.getString("COLUMN_COMMENT"))));
                }
            }
            return attributes;
        } catch (Exception e) {
            throw new StarRocksCatalogException(
                    String.format(
                            "Failed to get column attributes for `%s`.`%s`.",
                            databaseName, tableName),
                    e);
        }
    }

    @VisibleForTesting
    Connection getConnection() {
        try {
            Method m = StarRocksCatalog.class.getDeclaredMethod("getConnection");
            m.setAccessible(true);
            return (Connection) m.invoke(this);
        } catch (InvocationTargetException | NoSuchMethodException | IllegalAccessException e) {
            throw new RuntimeException("Failed to get connection from StarRocksCatalog", e);
        }
    }

    private void checkTableArgument(String databaseName, String tableName) {
        Preconditions.checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(databaseName),
                "Database name cannot be null or empty.");
        Preconditions.checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(tableName),
                "Table name cannot be null or empty.");
    }

    private static StarRocksColumn restoreExistingAttributes(
            StarRocksColumn column, ExistingColumnAttributes existing) {
        boolean restoreDefault =
                column.getDefaultValue().isEmpty() && existing.getDefaultValue().isPresent();
        boolean restoreComment =
                column.getColumnComment().isEmpty() && existing.getComment().isPresent();
        Integer columnSize = column.getColumnSize().orElse(null);
        boolean preserveBareVarbinary =
                StarRocksUtils.VARBINARY.equals(existing.columnType)
                        && StarRocksUtils.VARBINARY.equalsIgnoreCase(column.getDataType())
                        && columnSize != null
                        && columnSize > 0
                        && columnSize <= StarRocksUtils.MAX_VARBINARY_SIZE;
        if (!restoreDefault && !restoreComment && !preserveBareVarbinary) {
            return column;
        }
        return new StarRocksColumn.Builder()
                .setColumnName(column.getColumnName())
                .setOrdinalPosition(column.getOrdinalPosition())
                .setDataType(column.getDataType())
                .setNullable(column.isNullable())
                .setDefaultValue(
                        restoreDefault
                                ? escape(existing.getDefaultValue().get())
                                : column.getDefaultValue().orElse(null))
                .setColumnSize(preserveBareVarbinary ? null : columnSize)
                .setDecimalDigits(column.getDecimalDigits().orElse(null))
                .setColumnComment(
                        restoreComment
                                ? escape(existing.getComment().get())
                                : column.getColumnComment().orElse(null))
                .build();
    }

    private static String normalizeColumnName(String columnName) {
        return columnName.toLowerCase(Locale.ROOT);
    }

    private static String normalizeColumnType(String dataType, String columnType) {
        // MySQL-compatible metadata exposes BOOLEAN as tinyint(1) and integer display widths.
        if ("tinyint(1)".equalsIgnoreCase(columnType)) {
            return "BOOLEAN";
        }
        String type = dataType.toUpperCase(Locale.ROOT);
        switch (type) {
            case "CHAR":
            case "VARCHAR":
            case "DECIMAL":
            case "VARBINARY":
                return columnType.toUpperCase(Locale.ROOT).replace(" ", "");
            default:
                return type;
        }
    }

    private String buildColumnStmt(StarRocksColumn column) {
        StringBuilder builder = new StringBuilder();
        builder.append("`");
        builder.append(column.getColumnName());
        builder.append("` ");
        builder.append(getFullColumnType(column));
        builder.append(" ");
        builder.append(column.isNullable() ? "NULL" : "NOT NULL");
        if (column.getDefaultValue().isPresent()) {
            builder.append(String.format(" DEFAULT \"%s\"", column.getDefaultValue().get()));
        }

        if (column.getColumnComment().isPresent()) {
            builder.append(String.format(" COMMENT \"%s\"", column.getColumnComment().get()));
        }
        return builder.toString();
    }

    private static String getFullColumnType(StarRocksColumn column) {
        String dataType = column.getDataType().toUpperCase(Locale.ROOT);
        Optional<Integer> columnSize = column.getColumnSize();
        Optional<Integer> decimalDigits = column.getDecimalDigits();
        switch (dataType) {
            case "DECIMAL":
                Preconditions.checkArgument(
                        columnSize.isPresent(), "DECIMAL type must have column size");
                Preconditions.checkArgument(
                        decimalDigits.isPresent(), "DECIMAL type must have decimal digits");
                return String.format(
                        Locale.ROOT, "DECIMAL(%d,%d)", columnSize.get(), decimalDigits.get());
            case "CHAR":
            case "VARCHAR":
                Preconditions.checkArgument(
                        columnSize.isPresent(), dataType + " type must have column size");
                return String.format(Locale.ROOT, "%s(%d)", dataType, columnSize.get());
            case "VARBINARY":
                return columnSize.map(size -> "VARBINARY(" + size + ")").orElse(dataType);
            default:
                return dataType;
        }
    }

    private static String comparableType(String type) {
        return StarRocksUtils.VARBINARY.equals(type)
                ? "VARBINARY(" + StarRocksUtils.MAX_VARBINARY_SIZE + ")"
                : type;
    }

    @VisibleForTesting
    static final class ExistingColumnAttributes {
        private final String columnType;
        private final boolean nullable;
        private final Optional<String> defaultValue;
        private final Optional<String> comment;

        ExistingColumnAttributes(
                String columnType,
                boolean nullable,
                Optional<String> defaultValue,
                Optional<String> comment) {
            this.columnType = columnType;
            this.nullable = nullable;
            this.defaultValue = Objects.requireNonNull(defaultValue);
            this.comment = Objects.requireNonNull(comment);
        }

        List<String> differencesFrom(StarRocksColumn target) {
            List<String> differences = new ArrayList<>();
            String targetType = getFullColumnType(target);
            if (!comparableType(columnType).equals(comparableType(targetType))) {
                differences.add(
                        String.format("expected type %s, actual %s", targetType, columnType));
            }
            if (nullable != target.isNullable()) {
                differences.add(
                        String.format(
                                "expected nullable=%s, actual=%s", target.isNullable(), nullable));
            }
            if (!Objects.equals(
                    escape(defaultValue.orElse(null)), target.getDefaultValue().orElse(null))) {
                differences.add("default differs");
            }
            if (!Objects.equals(
                    escape(comment.orElse(null)), target.getColumnComment().orElse(null))) {
                differences.add("comment differs");
            }
            return differences;
        }

        Optional<String> getDefaultValue() {
            return defaultValue;
        }

        Optional<String> getComment() {
            return comment;
        }
    }
}
