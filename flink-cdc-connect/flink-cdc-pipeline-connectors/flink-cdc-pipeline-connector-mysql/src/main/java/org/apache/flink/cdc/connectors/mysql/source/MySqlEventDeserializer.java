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
import org.apache.flink.cdc.common.data.GenericArrayData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.ChangeEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.connectors.mysql.source.parser.CustomMySqlAntlrDdlParser;
import org.apache.flink.cdc.connectors.mysql.table.MySqlReadableMetadata;
import org.apache.flink.cdc.debezium.event.DebeziumEventDeserializationSchema;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;
import org.apache.flink.table.data.TimestampData;

import com.esri.core.geometry.ogc.OGCGeometry;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.data.EnumSet;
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
import java.util.Base64;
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

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(MySqlEventDeserializer.class);

    public static final String SCHEMA_CHANGE_EVENT_KEY_NAME =
            "io.debezium.connector.mysql.SchemaChangeKey";

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final boolean includeSchemaChanges;
    private final boolean tinyInt1isBit;
    private final boolean includeComments;
    private final GeometryCorruptedHandlingMode geometryCorruptedHandlingMode;

    private transient Tables tables;
    private transient CustomMySqlAntlrDdlParser customParser;

    private final List<MySqlReadableMetadata> readableMetadataList;
    private final boolean isTableIdCaseInsensitive;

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
                GeometryCorruptedHandlingMode.FAIL);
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
                GeometryCorruptedHandlingMode.FAIL);
    }

    public MySqlEventDeserializer(
            DebeziumChangelogMode changelogMode,
            boolean includeSchemaChanges,
            List<MySqlReadableMetadata> readableMetadataList,
            boolean includeComments,
            boolean tinyInt1isBit,
            boolean isTableIdCaseInsensitive,
            GeometryCorruptedHandlingMode geometryCorruptedHandlingMode) {
        super(new MySqlSchemaDataTypeInference(), changelogMode);
        this.includeSchemaChanges = includeSchemaChanges;
        this.readableMetadataList = readableMetadataList;
        this.includeComments = includeComments;
        this.tinyInt1isBit = tinyInt1isBit;
        this.isTableIdCaseInsensitive = isTableIdCaseInsensitive;
        this.geometryCorruptedHandlingMode = geometryCorruptedHandlingMode;
    }

    /**
     * How to handle a GEOMETRY/POINT value that MySQL stores but that cannot be converted to
     * GeoJSON (MySQL does not validate spatial data on write, so e.g. a self-intersecting POLYGON
     * inserts without error but fails this conversion on every read, see FLINK-41300).
     *
     * <p>{@link #RAW} is the only mode that preserves the original value instead of discarding it:
     * WKB (Well-Known Binary) is a standard spatial interchange format already understood by
     * PostGIS, GEOS, Shapely, and JTS (which Flink CDC itself depends on), so a downstream
     * transform UDF can recover the geometry from the raw bytes using any of those libraries,
     * without this connector (or MySQL) ever needing to parse it successfully. The trade-off,
     * documented alongside the {@code scan.geometry.corrupted.handling-mode} option, is that the
     * column's JSON shape then differs between successfully- and unsuccessfully-converted rows; a
     * UDF consuming the column distinguishes the two by checking for the {@code wkb} key.
     */
    public enum GeometryCorruptedHandlingMode {
        FAIL,
        NULL,
        RAW;

        public static GeometryCorruptedHandlingMode fromConfigValue(String value) {
            switch (value.toLowerCase()) {
                case "fail":
                    return FAIL;
                case "null":
                    return NULL;
                case "raw":
                    return RAW;
                default:
                    throw new IllegalArgumentException(
                            String.format(
                                    "Invalid value for option '%s'. Supported values are "
                                            + "[fail, null, raw], but was: %s",
                                    MySqlDataSourceOptions.SCAN_GEOMETRY_CORRUPTED_HANDLING_MODE
                                            .key(),
                                    value));
            }
        }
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
                changes.forEach(this::applyChangeEvent);
                return changes;
            } catch (IOException e) {
                throw new IllegalStateException("Failed to parse the schema change : " + record, e);
            }
        }
        return Collections.emptyList();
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
        Map<String, String> metadataMap = new HashMap<>();
        readableMetadataList.forEach(
                (mySqlReadableMetadata -> {
                    Object metadata = mySqlReadableMetadata.getConverter().read(record);
                    if (mySqlReadableMetadata.equals(MySqlReadableMetadata.OP_TS)) {
                        metadataMap.put(
                                mySqlReadableMetadata.getKey(),
                                String.valueOf(((TimestampData) metadata).getMillisecond()));
                    } else {
                        metadataMap.put(mySqlReadableMetadata.getKey(), String.valueOf(metadata));
                    }
                }));
        return metadataMap;
    }

    @Override
    protected Object convertToArray(Object dbzObj, Schema schema) throws Exception {
        if (EnumSet.LOGICAL_NAME.equals(schema.name()) && dbzObj instanceof String) {
            // Debezium represents a MySQL SET value as a comma separated string like "a,b,c".
            String value = (String) dbzObj;
            if (value.isEmpty()) {
                return new GenericArrayData(new Object[0]);
            }
            String[] elements = value.split(",", -1);
            Object[] array = new Object[elements.length];
            for (int i = 0; i < elements.length; i++) {
                array[i] = BinaryStringData.fromString(elements[i]);
            }
            return new GenericArrayData(array);
        }
        return super.convertToArray(dbzObj, schema);
    }

    @Override
    protected Object convertToString(Object dbzObj, Schema schema) {
        // the Geometry datatype in MySQL will be converted to
        // a String with Json format
        if (Point.LOGICAL_NAME.equals(schema.name())
                || Geometry.LOGICAL_NAME.equals(schema.name())) {
            Struct geometryStruct = (Struct) dbzObj;
            byte[] wkb = geometryStruct.getBytes("wkb");
            Optional<Integer> srid = Optional.ofNullable(geometryStruct.getInt32("srid"));
            try {
                String geoJson = OGCGeometry.fromBinary(ByteBuffer.wrap(wkb)).asGeoJson();
                JsonNode originGeoNode = OBJECT_MAPPER.readTree(geoJson);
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
                String errorDetail =
                        String.format(
                                "Failed to convert value of column '%s' in table '%s' to geometry JSON.",
                                currentColumnName, currentTableId);
                switch (geometryCorruptedHandlingMode) {
                    case NULL:
                        if (!isNullableColumn(currentTableId, currentColumnName)) {
                            // Emitting NULL for a NOT NULL column would violate the schema the
                            // sink was created with, so fail as if the mode were "fail".
                            throw new IllegalArgumentException(
                                    errorDetail
                                            + " The column is NOT NULL, so it cannot be emitted as"
                                            + " NULL. Use the \"raw\" mode or fix the value in"
                                            + " MySQL.",
                                    e);
                        }
                        // Log only the cause's message: a stack trace per bad row floods the logs.
                        LOG.warn(
                                "{} Emitting NULL for this value instead. Cause: {}",
                                errorDetail,
                                e.toString());
                        return null;
                    case RAW:
                        // Base64-encode the exact bytes MySQL returned (read above, before the
                        // failing conversion) rather than losing them: a downstream transform UDF
                        // can decode this with any standard WKB-capable geometry library.
                        LOG.warn(
                                "{} Emitting the raw WKB bytes instead. Cause: {}",
                                errorDetail,
                                e.toString());
                        String rawJson =
                                String.format(
                                        "{\"wkb\":\"%s\",\"srid\":%d}",
                                        Base64.getEncoder().encodeToString(wkb), srid.orElse(0));
                        return BinaryStringData.fromString(rawJson);
                    case FAIL:
                    default:
                        throw new IllegalArgumentException(errorDetail, e);
                }
            }
        } else {
            return BinaryStringData.fromString(dbzObj.toString());
        }
    }

    /**
     * Whether the column is nullable in the table schema sent downstream. Debezium marks every
     * geometry field schema as optional, so nullability is taken from the cached {@link
     * CreateTableEvent} instead, which the record emitter fills before deserializing a record. A
     * column of an unknown table is treated as NOT NULL.
     */
    private boolean isNullableColumn(TableId tableId, String columnName) {
        CreateTableEvent createTableEvent = getCreateTableEventCache().get(toDbzTableId(tableId));
        return createTableEvent != null
                && createTableEvent
                        .getSchema()
                        .getColumn(columnName)
                        .map(column -> column.getType().isNullable())
                        .orElse(false);
    }
}
