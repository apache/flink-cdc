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

import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfigFactory;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;

import io.debezium.data.Envelope;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PostgresDataSource}. */
class PostgresDataSourceTest {

    private static final io.debezium.relational.TableId DBZ_TABLE_ID =
            new io.debezium.relational.TableId(null, "public", "orders");

    @Test
    void testPassesConfiguredUnavailableValuePlaceholderToDeserializer() {
        Properties properties = new Properties();
        properties.setProperty("toasted.value.placeholder", "__toast_missing");
        PostgresEventDeserializer deserializer = upsertDeserializer(properties);

        assertThatThrownBy(
                        () ->
                                deserializer.deserializeDataChangeRecord(
                                        updateRecord(
                                                Schema.OPTIONAL_STRING_SCHEMA, "__toast_missing")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("column 'note'");
    }

    @Test
    void testPassesHexUnavailableValuePlaceholderToDeserializer() {
        Properties properties = new Properties();
        properties.setProperty("toasted.value.placeholder", "hex:00ff00ff");
        PostgresEventDeserializer deserializer = upsertDeserializer(properties);

        assertThatThrownBy(
                        () ->
                                deserializer.deserializeDataChangeRecord(
                                        updateRecord(
                                                Schema.OPTIONAL_BYTES_SCHEMA,
                                                new byte[] {0, (byte) 0xff, 0, (byte) 0xff})))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("column 'note'");
    }

    @Test
    void testPassesSanitizeFieldNamesToDeserializer() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("sanitize.field.names", "true");
        PostgresEventDeserializer deserializer = upsertDeserializer(properties);
        deserializer.setDeleteBeforeColumns(DBZ_TABLE_ID, Collections.singleton("order-id"));
        deserializer
                .getCreateTableEventCache()
                .put(
                        DBZ_TABLE_ID,
                        new CreateTableEvent(
                                TableId.tableId("public", "orders"),
                                org.apache.flink.cdc.common.schema.Schema.newBuilder()
                                        .physicalColumn("order-id", DataTypes.INT().notNull())
                                        .primaryKey("order-id")
                                        .build()));
        Schema keySchema = SchemaBuilder.struct().field("order_id", Schema.INT32_SCHEMA).build();
        Schema envelopeSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.BEFORE, keySchema)
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .build();

        DataChangeEvent event =
                deserializer
                        .deserializeDataChangeRecord(
                                new SourceRecord(
                                        Collections.emptyMap(),
                                        Collections.emptyMap(),
                                        "server.public.orders",
                                        keySchema,
                                        new Struct(keySchema).put("order_id", 1),
                                        envelopeSchema,
                                        new Struct(envelopeSchema)
                                                .put(Envelope.FieldName.OPERATION, "d")))
                        .get(0);

        assertThat(event.op()).isEqualTo(OperationType.DELETE);
        assertThat(event.before().getInt(0)).isEqualTo(1);
    }

    private static PostgresEventDeserializer upsertDeserializer(Properties debeziumProperties) {
        PostgresSourceConfigFactory configFactory = new PostgresSourceConfigFactory();
        configFactory.hostname("localhost");
        configFactory.port(5432);
        configFactory.username("user");
        configFactory.password("password");
        configFactory.database("db0");
        configFactory.tableList("public.orders");
        configFactory.debeziumProperties(debeziumProperties);
        PostgresDataSource dataSource =
                new PostgresDataSource(
                        configFactory, Collections.emptyList(), DebeziumChangelogMode.UPSERT);
        FlinkSourceProvider provider = (FlinkSourceProvider) dataSource.getEventSourceProvider();
        return (PostgresEventDeserializer)
                ((PostgresDataSource.PostgresPipelineSource<?>) provider.getSource())
                        .getDeserializationSchema();
    }

    private static SourceRecord updateRecord(Schema noteSchema, Object note) {
        Schema rowSchema =
                SchemaBuilder.struct()
                        .field("id", Schema.INT32_SCHEMA)
                        .field("note", noteSchema)
                        .optional()
                        .build();
        Schema envelopeSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.BEFORE, rowSchema)
                        .field(Envelope.FieldName.AFTER, rowSchema)
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .build();
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                "server.public.orders",
                null,
                null,
                envelopeSchema,
                new Struct(envelopeSchema)
                        .put(Envelope.FieldName.OPERATION, "u")
                        .put(
                                Envelope.FieldName.AFTER,
                                new Struct(rowSchema).put("id", 1).put("note", note)));
    }
}
