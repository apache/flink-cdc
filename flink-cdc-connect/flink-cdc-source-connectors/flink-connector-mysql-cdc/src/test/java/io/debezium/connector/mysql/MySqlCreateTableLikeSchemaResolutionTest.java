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

package io.debezium.connector.mysql;

import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaChangeEvent;
import io.debezium.schema.SchemaChangeEvent.SchemaChangeEventType;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@code CREATE TABLE ... LIKE} schema resolution helpers in {@link
 * MySqlStreamingChangeEventSource}.
 */
class MySqlCreateTableLikeSchemaResolutionTest {

    private TableId extractReferenceTable(String sql, String currentDatabase) {
        TableId[] tables = MySqlStreamingChangeEventSource.extractLikeTables(sql, currentDatabase);
        return tables == null ? null : tables[1];
    }

    private TableId extractNewTable(String sql, String currentDatabase) {
        TableId[] tables = MySqlStreamingChangeEventSource.extractLikeTables(sql, currentDatabase);
        return tables == null ? null : tables[0];
    }

    @Test
    void testExtractSimpleLikeReference() {
        TableId ref =
                extractReferenceTable("CREATE TABLE new_shard LIKE template_table", "test_db");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("test_db");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    void testExtractBacktickQuotedReference() {
        TableId ref =
                extractReferenceTable("CREATE TABLE `new_shard` LIKE `template_table`", "test_db");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("test_db");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    void testExtractCrossDatabaseReference() {
        TableId ref =
                extractReferenceTable(
                        "CREATE TABLE `db1`.`new_shard` LIKE `db2`.`template_table`", "db1");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("db2");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    void testExtractCrossDatabaseReferenceWithoutBackticks() {
        TableId ref =
                extractReferenceTable("CREATE TABLE db1.new_shard LIKE db2.template_table", "db1");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("db2");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    void testExtractIfNotExistsLikeReference() {
        TableId ref =
                extractReferenceTable(
                        "CREATE TABLE IF NOT EXISTS new_shard LIKE template_table", "test_db");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("test_db");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    void testCaseInsensitive() {
        TableId ref =
                extractReferenceTable("create table new_shard like template_table", "test_db");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("test_db");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    void testHandleLeadingSqlComment() {
        TableId ref =
                extractReferenceTable(
                        "/* Test Mock */ CREATE TABLE new_shard LIKE template_table", "test_db");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("test_db");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    void testHandleTrailingSemicolonAndComment() {
        TableId ref =
                extractReferenceTable(
                        "CREATE TABLE new_shard LIKE template_table /* audit */;", "test_db");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("test_db");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    void testReturnNullForNonLikeDdl() {
        assertThat(extractReferenceTable("CREATE TABLE t(id INT PRIMARY KEY)", "test_db")).isNull();
        assertThat(extractReferenceTable("ALTER TABLE t ADD COLUMN c INT", "test_db")).isNull();
        assertThat(extractReferenceTable("DROP TABLE t", "test_db")).isNull();
        assertThat(extractReferenceTable("INSERT INTO t VALUES (1)", "test_db")).isNull();
    }

    @Test
    void testReturnNullForCreateTableAsSelect() {
        assertThat(
                        extractReferenceTable(
                                "CREATE TABLE new_table AS SELECT * FROM old_table", "test_db"))
                .isNull();
    }

    @Test
    void testExtractWithMixedQuoting() {
        TableId ref =
                extractReferenceTable(
                        "CREATE TABLE `db1`.new_shard LIKE `db2`.template_table", "db1");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("db2");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    void testExtractNewTableAndDatabase() {
        TableId newTable =
                extractNewTable("CREATE TABLE `db1`.new_shard LIKE `db2`.template_table", "db1");
        assertThat(newTable).isNotNull();
        assertThat(newTable.catalog()).isEqualTo("db1");
        assertThat(newTable.table()).isEqualTo("new_shard");
    }

    @Test
    void testFallBackToCurrentDatabaseForUnqualifiedNewTable() {
        TableId newTable = extractNewTable("CREATE TABLE new_shard LIKE template_table", "db1");
        assertThat(newTable).isNotNull();
        assertThat(newTable.catalog()).isEqualTo("db1");
        assertThat(newTable.table()).isEqualTo("new_shard");
    }

    @Test
    void testExtractIdentifiersContainingDollarSign() {
        TableId[] tables =
                MySqlStreamingChangeEventSource.extractLikeTables(
                        "CREATE TABLE new_shard$2 LIKE template$table", "test_db");
        assertThat(tables).isNotNull();
        assertThat(tables[0].table()).isEqualTo("new_shard$2");
        assertThat(tables[1].table()).isEqualTo("template$table");
    }

    @Test
    void testTreatEmptyAndSingleDatabaseEventAsNoTableChanges() {
        assertThat(MySqlStreamingChangeEventSource.hasNoTableChanges(Collections.emptyList()))
                .isTrue();
        assertThat(
                        MySqlStreamingChangeEventSource.hasNoTableChanges(
                                Collections.singletonList(
                                        schemaChangeEvent(SchemaChangeEventType.DATABASE))))
                .isTrue();
    }

    @Test
    void testDoNotTreatTableEventsOrMultiEventBatchesAsNoTableChanges() {
        assertThat(
                        MySqlStreamingChangeEventSource.hasNoTableChanges(
                                Collections.singletonList(
                                        schemaChangeEvent(SchemaChangeEventType.CREATE))))
                .isFalse();
        assertThat(
                        MySqlStreamingChangeEventSource.hasNoTableChanges(
                                Collections.singletonList(
                                        schemaChangeEvent(SchemaChangeEventType.ALTER))))
                .isFalse();
        assertThat(
                        MySqlStreamingChangeEventSource.hasNoTableChanges(
                                Collections.singletonList(
                                        schemaChangeEvent(SchemaChangeEventType.DROP))))
                .isFalse();
        assertThat(
                        MySqlStreamingChangeEventSource.hasNoTableChanges(
                                Arrays.asList(
                                        schemaChangeEvent(SchemaChangeEventType.DATABASE),
                                        schemaChangeEvent(SchemaChangeEventType.CREATE))))
                .isFalse();
    }

    private static SchemaChangeEvent schemaChangeEvent(SchemaChangeEventType type) {
        Partition partition = Collections::emptyMap;
        OffsetContext offsetContext = Mockito.mock(OffsetContext.class);
        Mockito.when(offsetContext.getOffset()).thenReturn(Collections.emptyMap());
        Mockito.when(offsetContext.getSourceInfo())
                .thenReturn(new Struct(SchemaBuilder.struct().build()));
        return SchemaChangeEvent.of(
                type, partition, offsetContext, "test_db", null, "DDL", null, false);
    }
}
