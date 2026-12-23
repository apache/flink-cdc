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

package org.apache.flink.cdc.connectors.postgres.source;

import org.apache.flink.cdc.common.annotation.Internal;
import org.apache.flink.cdc.common.data.DateData;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.TimeData;
import org.apache.flink.cdc.common.data.ZonedTimestampData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.types.DecimalType;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.connectors.postgres.table.PostgreSQLReadableMetadata;
import org.apache.flink.cdc.connectors.postgres.utils.PostgresSchemaUtils;
import org.apache.flink.cdc.debezium.event.DebeziumEventDeserializationSchema;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.util.Preconditions;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.config.CommonConnectorConfig.FieldNameAdjustmentMode;
import io.debezium.data.Envelope;
import io.debezium.data.geometry.Geography;
import io.debezium.data.geometry.Geometry;
import io.debezium.data.geometry.Point;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.schema.FieldNameSelector;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.io.WKBReader;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** Event deserializer for {@link PostgresDataSource}. */
@Internal
public class PostgresEventDeserializer extends DebeziumEventDeserializationSchema {

    private static final long serialVersionUID = 1L;
    private List<PostgreSQLReadableMetadata> readableMetadataList;
    private final boolean includeDatabaseInTableId;
    private final String databaseName;
    private final byte[] unavailableValuePlaceholder;
    private final String unavailableValuePlaceholderString;
    private final String unavailableValueUuidPlaceholder;
    private final FieldNameAdjustmentMode fieldNameAdjustmentMode;
    private final boolean deleteNonKeyNullAsDefault;
    private final Map<io.debezium.relational.TableId, Set<String>> deleteBeforeColumns =
            new HashMap<>();
    private transient FieldNameSelector.FieldNamer<String> fieldNamer;

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    public PostgresEventDeserializer(DebeziumChangelogMode changelogMode) {
        this(changelogMode, new ArrayList<>(), false, null);
    }

    public PostgresEventDeserializer(
            DebeziumChangelogMode changelogMode,
            List<PostgreSQLReadableMetadata> readableMetadataList) {
        this(changelogMode, readableMetadataList, false, null);
    }

    public PostgresEventDeserializer(
            DebeziumChangelogMode changelogMode,
            List<PostgreSQLReadableMetadata> readableMetadataList,
            boolean includeDatabaseInTableId) {
        this(changelogMode, readableMetadataList, includeDatabaseInTableId, null);
    }

    public PostgresEventDeserializer(
            DebeziumChangelogMode changelogMode,
            List<PostgreSQLReadableMetadata> readableMetadataList,
            boolean includeDatabaseInTableId,
            String databaseName) {
        this(changelogMode, readableMetadataList, includeDatabaseInTableId, databaseName, false);
    }

    public PostgresEventDeserializer(
            DebeziumChangelogMode changelogMode,
            List<PostgreSQLReadableMetadata> readableMetadataList,
            boolean includeDatabaseInTableId,
            String databaseName,
            boolean deleteNonKeyNullAsDefault) {
        this(
                changelogMode,
                readableMetadataList,
                includeDatabaseInTableId,
                databaseName,
                RelationalDatabaseConnectorConfig.DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER.getBytes(),
                FieldNameAdjustmentMode.NONE,
                deleteNonKeyNullAsDefault);
    }

    public PostgresEventDeserializer(
            DebeziumChangelogMode changelogMode,
            List<PostgreSQLReadableMetadata> readableMetadataList,
            boolean includeDatabaseInTableId,
            String databaseName,
            byte[] unavailableValuePlaceholder,
            FieldNameAdjustmentMode fieldNameAdjustmentMode,
            boolean deleteNonKeyNullAsDefault) {
        super(new PostgresSchemaDataTypeInference(), changelogMode);
        this.readableMetadataList = readableMetadataList;
        this.includeDatabaseInTableId = includeDatabaseInTableId;
        this.databaseName = databaseName;
        this.unavailableValuePlaceholder = unavailableValuePlaceholder;
        // Debezium emits the placeholder of string columns decoded with the platform charset
        this.unavailableValuePlaceholderString = new String(unavailableValuePlaceholder);
        this.unavailableValueUuidPlaceholder =
                UUID.nameUUIDFromBytes(unavailableValuePlaceholder).toString();
        this.fieldNameAdjustmentMode = fieldNameAdjustmentMode;
        this.deleteNonKeyNullAsDefault = deleteNonKeyNullAsDefault;
    }

    public DebeziumChangelogMode getChangelogMode() {
        return changelogMode;
    }

    public void setDeleteBeforeColumns(
            io.debezium.relational.TableId tableId, Set<String> columns) {
        deleteBeforeColumns.put(tableId, new HashSet<>(columns));
    }

    @Override
    public List<DataChangeEvent> deserializeDataChangeRecord(SourceRecord record) throws Exception {
        Envelope.Operation operation = Envelope.operationFor(record);
        TableId tableId = getTableId(record);
        if (changelogMode == DebeziumChangelogMode.UPSERT) {
            if (operation == Envelope.Operation.DELETE) {
                return Collections.singletonList(
                        DataChangeEvent.deleteEvent(
                                tableId,
                                extractDeleteRecord(record, tableId),
                                getMetadata(record)));
            }
            // A snapshot READ is checked as well, since backfill may merge a concurrent UPDATE
            // into it. A primary key change is emitted as a DELETE and a CREATE.
            checkAfterValuesAvailable(record);
        }
        List<DataChangeEvent> events;
        try {
            events = super.deserializeDataChangeRecord(record);
        } catch (NullPointerException e) {
            if (changelogMode == DebeziumChangelogMode.ALL
                    && (operation == Envelope.Operation.UPDATE
                            || operation == Envelope.Operation.DELETE)
                    && fieldStruct((Struct) record.value(), Envelope.FieldName.BEFORE) == null) {
                throw new IllegalStateException(
                        String.format(
                                "Cannot deserialize %s event for PostgreSQL table '%s' with changelog-mode='all'. Maybe REPLICA IDENTITY is not FULL and the before image is unavailable. %s",
                                operation,
                                tableId,
                                PostgresSchemaUtils.replicaIdentityHint(
                                        PostgresSchemaUtils.toDbzTableId(tableId))),
                        e);
            }
            throw e;
        }
        if (changelogMode == DebeziumChangelogMode.UPSERT
                && operation == Envelope.Operation.UPDATE) {
            DataChangeEvent event = events.get(0);
            return Collections.singletonList(
                    DataChangeEvent.replaceEvent(tableId, event.after(), event.meta()));
        }
        return events;
    }

    /**
     * A REPLACE or INSERT event overwrites the whole row, so an unchanged TOASTed column that
     * PostgreSQL does not send under REPLICA IDENTITY DEFAULT must not be emitted as its
     * placeholder.
     */
    private void checkAfterValuesAvailable(SourceRecord record) {
        Struct after = fieldStruct((Struct) record.value(), Envelope.FieldName.AFTER);
        if (after == null) {
            return;
        }
        for (Field field : after.schema().fields()) {
            Preconditions.checkState(
                    !isUnavailableValue(after.get(field)),
                    "The value of column '%s' in table %s is unavailable in upsert changelog "
                            + "mode. This happens when a TOASTed column is unchanged by an UPDATE "
                            + "while the table is not configured with REPLICA IDENTITY FULL. "
                            + "Configure REPLICA IDENTITY FULL for the table.",
                    field.name(),
                    getTableId(record));
        }
    }

    private boolean isUnavailableValue(Object value) {
        if (value instanceof String) {
            String stringValue = (String) value;
            return unavailableValuePlaceholderString.equals(stringValue)
                    || isUnavailableHstoreJson(stringValue);
        }
        if (value instanceof byte[]) {
            return Arrays.equals(unavailableValuePlaceholder, (byte[]) value);
        }
        if (value instanceof ByteBuffer) {
            return ByteBuffer.wrap(unavailableValuePlaceholder).equals(value);
        }
        if (value instanceof Map) {
            return isUnavailableHstoreMap((Map<?, ?>) value);
        }
        if (value instanceof List) {
            return isUnavailableArrayList((List<?>) value);
        }
        return false;
    }

    private boolean isUnavailableHstoreJson(String value) {
        if (!value.startsWith("{") || !value.contains(unavailableValuePlaceholderString)) {
            return false;
        }
        try {
            return isUnavailableHstoreMap(OBJECT_MAPPER.readValue(value, Map.class));
        } catch (Exception e) {
            return false;
        }
    }

    private boolean isUnavailableHstoreMap(Map<?, ?> value) {
        return value.size() == 1
                && value.containsKey(unavailableValuePlaceholderString)
                && unavailableValuePlaceholderString.equals(
                        value.get(unavailableValuePlaceholderString));
    }

    private boolean isUnavailableArrayList(List<?> value) {
        if (value.size() == 1) {
            Object element = value.get(0);
            if (element instanceof String) {
                return unavailableValuePlaceholderString.equals(element)
                        || unavailableValueUuidPlaceholder.equals(element);
            }
            if (element instanceof byte[]) {
                return Arrays.equals(unavailableValuePlaceholder, (byte[]) element);
            }
        }
        if (value.size() == unavailableValuePlaceholder.length) {
            boolean matchesInt = true;
            boolean matchesLong = true;
            for (int i = 0; i < unavailableValuePlaceholder.length; i++) {
                Object element = value.get(i);
                int expected = unavailableValuePlaceholder[i];
                matchesInt &= element instanceof Integer && ((Integer) element) == expected;
                matchesLong &= element instanceof Long && ((Long) element) == expected;
                if (!matchesInt && !matchesLong) {
                    return false;
                }
            }
            return matchesInt || matchesLong;
        }
        return false;
    }

    @Override
    protected RecordData extractBeforeDataRecord(Struct value, Schema valueSchema)
            throws Exception {
        Struct beforeValue = fieldStruct(value, Envelope.FieldName.BEFORE);
        Preconditions.checkNotNull(
                beforeValue,
                "Before data is null for UPDATE/DELETE event. "
                        + "This usually happens when the source table is not configured with "
                        + "REPLICA IDENTITY FULL. Schema name: "
                        + valueSchema.name());
        return super.extractBeforeDataRecord(value, valueSchema);
    }

    private RecordData extractDeleteRecord(SourceRecord record, TableId tableId) throws Exception {
        CreateTableEvent createTableEvent =
                getCreateTableEventCache()
                        .get(
                                new io.debezium.relational.TableId(
                                        null, tableId.getSchemaName(), tableId.getTableName()));
        if (createTableEvent == null || createTableEvent.getSchema().primaryKeys().isEmpty()) {
            throw new IllegalStateException(
                    "Cannot deserialize DELETE event for PostgreSQL table '"
                            + tableId
                            + "': a table schema with a primary key is required by changelog-mode='upsert'.");
        }
        org.apache.flink.cdc.common.schema.Schema schema = createTableEvent.getSchema();
        Set<String> beforeColumns =
                deleteBeforeColumns.get(
                        new io.debezium.relational.TableId(
                                null, tableId.getSchemaName(), tableId.getTableName()));
        if (beforeColumns == null) {
            throw new IllegalStateException(
                    "Cannot deserialize DELETE event for PostgreSQL table '"
                            + tableId
                            + "': replica identity metadata has not been initialized.");
        }
        Struct key = record.key() instanceof Struct ? (Struct) record.key() : null;
        Struct before = fieldStruct((Struct) record.value(), Envelope.FieldName.BEFORE);
        Object[] fields = new Object[schema.getColumnCount()];
        for (String primaryKey : schema.primaryKeys()) {
            String fieldName = structFieldName(primaryKey);
            Struct keySource = key;
            if (keySource == null
                    || keySource.schema().field(fieldName) == null
                    || keySource.getWithoutDefault(fieldName) == null) {
                keySource = before;
            }
            if (keySource == null
                    || keySource.schema().field(fieldName) == null
                    || keySource.getWithoutDefault(fieldName) == null) {
                throw new IllegalStateException(
                        "Cannot deserialize DELETE event for PostgreSQL table '"
                                + tableId
                                + "': primary key column '"
                                + primaryKey
                                + "' is missing, but changelog-mode='upsert' requires a complete delete key. Maybe the replica identity does not include this column. "
                                + "Please check that REPLICA IDENTITY DEFAULT or FULL is configured and primary key columns are captured.");
            }
            int index = schema.getColumnNames().indexOf(primaryKey);
            Column column = schema.getColumns().get(index);
            fields[index] =
                    createNotNullConverter(column.getType())
                            .convert(
                                    keySource.getWithoutDefault(fieldName),
                                    keySource.schema().field(fieldName).schema());
        }
        for (int index = 0; index < schema.getColumnCount(); index++) {
            Column column = schema.getColumns().get(index);
            if (schema.primaryKeys().contains(column.getName())) {
                continue;
            }
            String fieldName = structFieldName(column.getName());
            Object oldValue =
                    // Debezium may already have filled unavailable fields with SQL defaults.
                    !beforeColumns.contains(column.getName())
                                    || before == null
                                    || before.schema().field(fieldName) == null
                            ? null
                            : before.getWithoutDefault(fieldName);
            if (oldValue != null) {
                fields[index] =
                        createNotNullConverter(column.getType())
                                .convert(oldValue, before.schema().field(fieldName).schema());
            } else if (!column.getType().isNullable()) {
                if (!deleteNonKeyNullAsDefault) {
                    throw new IllegalStateException(
                            String.format(
                                    "Cannot deserialize DELETE event for PostgreSQL table '%s': non-primary-key column '%s' is NOT NULL, but its old value is null or unavailable. Set REPLICA IDENTITY FULL to capture complete old values, or enable scan.delete.non-key-null-as-default.enabled with changelog-mode='upsert' only if the downstream pipeline uses solely the primary key for deletes.",
                                    tableId, column.getName()));
                }
                fields[index] = deletePlaceholder(tableId, column);
            }
        }
        return new BinaryRecordDataGenerator((RowType) schema.toRowDataType()).generate(fields);
    }

    /** Maps a column name to its field name in Debezium structs, which may be sanitized. */
    private String structFieldName(String columnName) {
        if (fieldNamer == null) {
            fieldNamer =
                    FieldNameSelector.defaultNonRelationalSelector(
                            fieldNameAdjustmentMode.createAdjuster());
        }
        return fieldNamer.fieldNameFor(columnName);
    }

    private Object deletePlaceholder(TableId tableId, Column column) {
        switch (column.getType().getTypeRoot()) {
            case BOOLEAN:
                return false;
            case TINYINT:
                return (byte) 0;
            case SMALLINT:
                return (short) 0;
            case INTEGER:
                return 0;
            case DATE:
                return DateData.fromEpochDay(0);
            case TIME_WITHOUT_TIME_ZONE:
                return TimeData.fromMillisOfDay(0);
            case BIGINT:
                return 0L;
            case FLOAT:
                return 0.0f;
            case DOUBLE:
                return 0.0d;
            case DECIMAL:
                DecimalType type = (DecimalType) column.getType();
                return DecimalData.fromBigDecimal(
                        BigDecimal.ZERO, type.getPrecision(), type.getScale());
            case CHAR:
            case VARCHAR:
                return BinaryStringData.fromString("");
            case BINARY:
            case VARBINARY:
                return new byte[0];
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return org.apache.flink.cdc.common.data.TimestampData.fromMillis(0);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return LocalZonedTimestampData.fromEpochMillis(0);
            case TIMESTAMP_WITH_TIME_ZONE:
                return ZonedTimestampData.of(0, 0, "UTC");
            default:
                throw new IllegalStateException(
                        String.format(
                                "Cannot deserialize DELETE event for PostgreSQL table '%s': no placeholder is supported for NOT NULL non-primary-key column '%s' of type %s when scan.delete.non-key-null-as-default.enabled=true. Set REPLICA IDENTITY FULL to capture its old value.",
                                tableId, column.getName(), column.getType()));
        }
    }

    @Override
    protected List<SchemaChangeEvent> deserializeSchemaChangeRecord(SourceRecord record) {
        return Collections.emptyList();
    }

    @Override
    protected boolean isDataChangeRecord(SourceRecord record) {
        Schema valueSchema = record.valueSchema();
        Struct value = (Struct) record.value();
        return value != null
                && valueSchema != null
                && valueSchema.field(Envelope.FieldName.OPERATION) != null
                && value.getString(Envelope.FieldName.OPERATION) != null;
    }

    @Override
    protected boolean isSchemaChangeRecord(SourceRecord record) {
        return false;
    }

    @Override
    protected TableId getTableId(SourceRecord record) {
        String[] parts = record.topic().split("\\.");
        if (includeDatabaseInTableId && databaseName != null) {
            return TableId.tableId(databaseName, parts[1], parts[2]);
        } else {
            return TableId.tableId(parts[1], parts[2]);
        }
    }

    @Override
    protected Map<String, String> getMetadata(SourceRecord record) {
        Map<String, String> metadataMap = new HashMap<>();
        readableMetadataList.forEach(
                (postgresReadableMetadata -> {
                    Object metadata = postgresReadableMetadata.getConverter().read(record);
                    if (postgresReadableMetadata.equals(PostgreSQLReadableMetadata.OP_TS)) {
                        metadataMap.put(
                                postgresReadableMetadata.getKey(),
                                String.valueOf(((TimestampData) metadata).getMillisecond()));
                    } else {
                        metadataMap.put(
                                postgresReadableMetadata.getKey(), String.valueOf(metadata));
                    }
                }));
        return metadataMap;
    }

    @Override
    protected Object convertToString(Object dbzObj, Schema schema) {
        // the Geometry datatype in PostgreSQL will be converted to
        // a String with Json format
        if (Point.LOGICAL_NAME.equals(schema.name())
                || Geometry.LOGICAL_NAME.equals(schema.name())
                || Geography.LOGICAL_NAME.equals(schema.name())) {
            try {
                Struct geometryStruct = (Struct) dbzObj;
                byte[] wkb = geometryStruct.getBytes("wkb");

                WKBReader wkbReader = new WKBReader();
                org.locationtech.jts.geom.Geometry jtsGeom = wkbReader.read(wkb);

                Optional<Integer> srid = Optional.ofNullable(geometryStruct.getInt32("srid"));
                Map<String, Object> geometryInfo = new HashMap<>();
                String geometryType = jtsGeom.getGeometryType();
                geometryInfo.put("type", geometryType);

                if (geometryType.equals("GeometryCollection")) {
                    geometryInfo.put("geometries", jtsGeom.toText());
                } else {
                    Coordinate[] coordinates = jtsGeom.getCoordinates();
                    List<double[]> coordinateList = new ArrayList<>();
                    if (coordinates != null) {
                        for (Coordinate coordinate : coordinates) {
                            coordinateList.add(new double[] {coordinate.x, coordinate.y});
                            geometryInfo.put(
                                    "coordinates", new double[] {coordinate.x, coordinate.y});
                        }
                    }
                    geometryInfo.put(
                            "coordinates", OBJECT_MAPPER.writeValueAsString(coordinateList));
                }
                geometryInfo.put("srid", srid.orElse(0));
                return BinaryStringData.fromString(OBJECT_MAPPER.writeValueAsString(geometryInfo));
            } catch (Exception e) {
                throw new IllegalArgumentException(
                        String.format("Failed to convert %s to geometry JSON.", dbzObj), e);
            }
        } else {
            return BinaryStringData.fromString(dbzObj.toString());
        }
    }
}
