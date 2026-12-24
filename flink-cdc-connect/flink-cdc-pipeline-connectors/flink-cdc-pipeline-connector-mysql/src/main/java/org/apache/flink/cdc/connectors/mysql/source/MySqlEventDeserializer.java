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

package org.apache.flink.cdc.connectors.mysql.source;

import org.apache.flink.cdc.common.annotation.Internal;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.ChangeEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.connectors.mysql.source.parser.CustomMySqlAntlrDdlParser;
import org.apache.flink.cdc.connectors.mysql.table.MySqlReadableMetadata;
import org.apache.flink.cdc.debezium.event.DebeziumEventDeserializationSchema;
import org.apache.flink.cdc.debezium.event.SourceRecordEventDeserializer;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;
import org.apache.flink.cdc.debezium.table.DeserializationRuntimeConverter;
import org.apache.flink.table.data.TimestampData;

import com.esri.core.geometry.ogc.OGCGeometry;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.data.Envelope;
import io.debezium.data.geometry.Geometry;
import io.debezium.data.geometry.Point;
import io.debezium.relational.Tables;
import io.debezium.relational.history.HistoryRecord;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.debezium.connector.AbstractSourceInfo.DATABASE_NAME_KEY;
import static io.debezium.connector.AbstractSourceInfo.TABLE_NAME_KEY;
import static org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils.getHistoryRecord;
import static org.apache.flink.cdc.connectors.mysql.utils.MySqlSchemaUtils.toDbzTableId;

/** Event deserializer for {@link MySqlDataSource}. */
@Internal
public class MySqlEventDeserializer extends DebeziumEventDeserializationSchema {

    private static final Logger LOG = LoggerFactory.getLogger(MySqlEventDeserializer.class);
    private static final long serialVersionUID = 1L;

    public static final String SCHEMA_CHANGE_EVENT_KEY_NAME =
            "io.debezium.connector.mysql.SchemaChangeKey";

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final boolean includeSchemaChanges;
    private final boolean tinyInt1isBit;
    private final boolean includeComments;

    private transient Tables tables;
    private transient CustomMySqlAntlrDdlParser customParser;

    private final List<MySqlReadableMetadata> readableMetadataList;
    private final boolean isTableIdCaseInsensitive;
    private final boolean appendOnly;

    public MySqlEventDeserializer(
            DebeziumChangelogMode changelogMode,
            boolean includeSchemaChanges,
            boolean tinyInt1isBit,
            boolean isTableIdCaseInsensitive) {
        this(
                changelogMode,
                includeSchemaChanges,
                new ArrayList<>(),
                includeSchemaChanges,
                tinyInt1isBit,
                isTableIdCaseInsensitive,
                false);
    }

    public MySqlEventDeserializer(
            DebeziumChangelogMode changelogMode,
            boolean includeSchemaChanges,
            List<MySqlReadableMetadata> readableMetadataList,
            boolean includeComments,
            boolean tinyInt1isBit,
            boolean isTableIdCaseInsensitive) {
        this(
                changelogMode,
                includeSchemaChanges,
                readableMetadataList,
                includeComments,
                tinyInt1isBit,
                isTableIdCaseInsensitive,
                false);
    }

    public MySqlEventDeserializer(
            DebeziumChangelogMode changelogMode,
            boolean includeSchemaChanges,
            List<MySqlReadableMetadata> readableMetadataList,
            boolean includeComments,
            boolean tinyInt1isBit,
            boolean isTableIdCaseInsensitive,
            boolean appendOnly) {
        super(new MySqlSchemaDataTypeInference(), changelogMode);
        this.includeSchemaChanges = includeSchemaChanges;
        this.readableMetadataList = readableMetadataList;
        this.includeComments = includeComments;
        this.tinyInt1isBit = tinyInt1isBit;
        this.isTableIdCaseInsensitive = isTableIdCaseInsensitive;
        this.appendOnly = appendOnly;
    }

    @Override
    protected List<SchemaChangeEvent> deserializeSchemaChangeRecord(SourceRecord record) {
        if (includeSchemaChanges) {
            if (customParser == null) {
                customParser =
                        new CustomMySqlAntlrDdlParser(
                                includeComments, tinyInt1isBit, isTableIdCaseInsensitive);
                tables = new Tables();
            }

            try {
                HistoryRecord historyRecord = getHistoryRecord(record);

                String databaseName =
                        historyRecord.document().getString(HistoryRecord.Fields.DATABASE_NAME);
                String ddl =
                        historyRecord.document().getString(HistoryRecord.Fields.DDL_STATEMENTS);
                customParser.setCurrentDatabase(databaseName);
                customParser.parse(ddl, tables);
                List<SchemaChangeEvent> changes = customParser.getAndClearParsedEvents();
                if (appendOnly) {
                    changes.replaceAll(this::removePrimaryKeys);
                }
                changes.forEach(this::applyChangeEvent);
                return changes;
            } catch (IOException e) {
                throw new IllegalStateException("Failed to parse the schema change : " + record, e);
            }
        }
        return Collections.emptyList();
    }

    private SchemaChangeEvent removePrimaryKeys(SchemaChangeEvent changeEvent) {
        if (changeEvent instanceof CreateTableEvent) {
            CreateTableEvent createTableEvent = (CreateTableEvent) changeEvent;
            org.apache.flink.cdc.common.schema.Schema schema = createTableEvent.getSchema();
            return new CreateTableEvent(
                    createTableEvent.tableId(),
                    org.apache.flink.cdc.common.schema.Schema.newBuilder()
                            .setColumns(schema.getColumns())
                            .partitionKey(schema.partitionKeys())
                            .options(schema.options())
                            .comment(schema.comment())
                            .build());
        }
        return changeEvent;
    }

    @Override
    public void applyChangeEvent(ChangeEvent changeEvent) {
        if (changeEvent instanceof CreateTableEvent) {
            getCreateTableEventCache()
                    .put(toDbzTableId(changeEvent.tableId()), (CreateTableEvent) changeEvent);
        } else if (changeEvent instanceof DropTableEvent) {
            getCreateTableEventCache().remove(toDbzTableId(changeEvent.tableId()));
        }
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
        Schema keySchema = record.keySchema();
        return keySchema != null && SCHEMA_CHANGE_EVENT_KEY_NAME.equalsIgnoreCase(keySchema.name());
    }

    @Override
    protected TableId getTableId(SourceRecord record) {
        Struct value = (Struct) record.value();
        Struct source = value.getStruct(Envelope.FieldName.SOURCE);
        String dbName = source.getString(DATABASE_NAME_KEY);
        String tableName = source.getString(TABLE_NAME_KEY);
        return TableId.tableId(dbName, tableName);
    }

    @Override
    protected Map<String, String> getMetadata(SourceRecord record) {
        return getMetadata(record, null);
    }

    protected Map<String, String> getMetadata(SourceRecord record, String opType) {
        Map<String, String> metadataMap = new HashMap<>();
        readableMetadataList.forEach(
                (mySqlReadableMetadata -> {
                    if (mySqlReadableMetadata.equals(MySqlReadableMetadata.ROW_KIND)) {
                        if (appendOnly) {
                            // In append-only mode, map row_kind to the original operation type
                            metadataMap.put(mySqlReadableMetadata.getKey(), opType);
                        }
                        // Skip ROW_KIND in non-append-only mode since it throws
                        // UnsupportedOperationException
                    } else if (mySqlReadableMetadata.equals(MySqlReadableMetadata.OP_TS)) {
                        Object metadata = mySqlReadableMetadata.getConverter().read(record);
                        metadataMap.put(
                                mySqlReadableMetadata.getKey(),
                                String.valueOf(((TimestampData) metadata).getMillisecond()));
                    } else {
                        Object metadata = mySqlReadableMetadata.getConverter().read(record);
                        metadataMap.put(mySqlReadableMetadata.getKey(), String.valueOf(metadata));
                    }
                }));
        return metadataMap;
    }

    @Override
    public List<DataChangeEvent> deserializeDataChangeRecord(SourceRecord record) throws Exception {
        if (!appendOnly) {
            // Use default behavior when append-only is not enabled
            return super.deserializeDataChangeRecord(record);
        }

        // Append-only mode: convert all operations to INSERT events, but preserve original
        // operation type
        Envelope.Operation op = Envelope.operationFor(record);
        TableId tableId = getTableId(record);

        Struct value = (Struct) record.value();
        Schema valueSchema = record.valueSchema();

        if (op == Envelope.Operation.CREATE || op == Envelope.Operation.READ) {
            Map<String, String> meta = getMetadata(record, "+I");
            RecordData after = extractAfterData(value, valueSchema);
            return Collections.singletonList(DataChangeEvent.insertEvent(tableId, after, meta));
        } else if (op == Envelope.Operation.DELETE) {
            Map<String, String> meta = getMetadata(record, "-D");
            // For DELETE: convert to INSERT with before data
            RecordData before = extractBeforeData(value, valueSchema);
            return Collections.singletonList(DataChangeEvent.insertEvent(tableId, before, meta));
        } else if (op == Envelope.Operation.UPDATE) {
            // For UPDATE: convert to INSERT with after data (and optionally before data if ALL
            // mode)
            RecordData after = extractAfterData(value, valueSchema);
            List<DataChangeEvent> events = new ArrayList<>();

            if (changelogMode == DebeziumChangelogMode.ALL) {
                Map<String, String> beforeMeta = getMetadata(record, "-U");
                // Generate INSERT event for before data (UPDATE_BEFORE -> INSERT)
                RecordData before = extractBeforeData(value, valueSchema);
                events.add(DataChangeEvent.insertEvent(tableId, before, beforeMeta));
            }

            Map<String, String> afterMeta = getMetadata(record, "+U");
            // Generate INSERT event for after data (UPDATE_AFTER -> INSERT)
            events.add(DataChangeEvent.insertEvent(tableId, after, afterMeta));
            return events;
        } else {
            LOG.trace("Received {} operation, skip", op);
            return Collections.emptyList();
        }
    }

    private RecordData extractBeforeData(Struct value, Schema valueSchema) throws Exception {
        Schema beforeSchema =
                SourceRecordEventDeserializer.fieldSchema(valueSchema, Envelope.FieldName.BEFORE);
        Struct beforeValue =
                SourceRecordEventDeserializer.fieldStruct(value, Envelope.FieldName.BEFORE);
        return extractData(beforeValue, beforeSchema);
    }

    private RecordData extractAfterData(Struct value, Schema valueSchema) throws Exception {
        Schema afterSchema =
                SourceRecordEventDeserializer.fieldSchema(valueSchema, Envelope.FieldName.AFTER);
        Struct afterValue =
                SourceRecordEventDeserializer.fieldStruct(value, Envelope.FieldName.AFTER);
        return extractData(afterValue, afterSchema);
    }

    private RecordData extractData(Struct value, Schema valueSchema) throws Exception {
        if (value == null) {
            return null;
        }
        DataType dataType = schemaDataTypeInference.infer(value, valueSchema);
        DeserializationRuntimeConverter converter = createNotNullConverter(dataType);
        // Null-safe wrapper
        if (value == null) {
            return null;
        }
        return (RecordData) converter.convert(value, valueSchema);
    }

    @Override
    protected Object convertToString(Object dbzObj, Schema schema) {
        // the Geometry datatype in MySQL will be converted to
        // a String with Json format
        if (Point.LOGICAL_NAME.equals(schema.name())
                || Geometry.LOGICAL_NAME.equals(schema.name())) {
            try {
                Struct geometryStruct = (Struct) dbzObj;
                byte[] wkb = geometryStruct.getBytes("wkb");
                String geoJson = OGCGeometry.fromBinary(ByteBuffer.wrap(wkb)).asGeoJson();
                JsonNode originGeoNode = OBJECT_MAPPER.readTree(geoJson);
                Optional<Integer> srid = Optional.ofNullable(geometryStruct.getInt32("srid"));
                Map<String, Object> geometryInfo = new HashMap<>();
                String geometryType = originGeoNode.get("type").asText();
                geometryInfo.put("type", geometryType);
                if (geometryType.equals("GeometryCollection")) {
                    geometryInfo.put("geometries", originGeoNode.get("geometries"));
                } else {
                    geometryInfo.put("coordinates", originGeoNode.get("coordinates"));
                }
                geometryInfo.put("srid", srid.orElse(0));
                return BinaryStringData.fromString(
                        OBJECT_MAPPER.writer().writeValueAsString(geometryInfo));
            } catch (Exception e) {
                throw new IllegalArgumentException(
                        String.format("Failed to convert %s to geometry JSON.", dbzObj), e);
            }
        } else {
            return BinaryStringData.fromString(dbzObj.toString());
        }
    }
}
