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

package org.apache.flink.cdc.connectors.gbase8c;

import org.apache.flink.cdc.debezium.DebeziumSourceFunction;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;

import io.debezium.connector.postgresql.PostgresConnector;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class Gbase8cSQLSourceTest {

    @Test
    void shouldFailWhenRequiredOptionIsMissing() {
        assertThatThrownBy(
                        () ->
                                Gbase8cSQLSource.<String>builder()
                                        .database("test_db")
                                        .username("user")
                                        .password("password")
                                        .deserializer(new JsonDebeziumDeserializationSchema())
                                        .build())
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void shouldFailWhenSlotNameIsNull() {
        assertThatThrownBy(
                        () ->
                                Gbase8cSQLSource.<String>builder()
                                        .hostname("localhost")
                                        .database("test_db")
                                        .username("user")
                                        .password("password")
                                        .slotName(null)
                                        .deserializer(new JsonDebeziumDeserializationSchema())
                                        .build())
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void shouldSetDebeziumProperties() throws Exception {
        Properties debeziumProperties = new Properties();
        debeziumProperties.setProperty("snapshot.mode", "never");

        DebeziumSourceFunction<String> source =
                Gbase8cSQLSource.<String>builder()
                        .hostname("localhost")
                        .port(15432)
                        .database("test_db")
                        .schemaList("public")
                        .tableList("public.orders")
                        .username("user")
                        .password("password")
                        .decodingPluginName("pgoutput")
                        .slotName("flink_slot")
                        .debeziumProperties(debeziumProperties)
                        .deserializer(new JsonDebeziumDeserializationSchema())
                        .build();

        Properties properties = getProperties(source);
        assertThat(properties.getProperty("connector.class"))
                .isEqualTo(PostgresConnector.class.getCanonicalName());
        assertThat(properties.getProperty("database.hostname")).isEqualTo("localhost");
        assertThat(properties.getProperty("database.port")).isEqualTo("15432");
        assertThat(properties.getProperty("database.dbname")).isEqualTo("test_db");
        assertThat(properties.getProperty("database.user")).isEqualTo("user");
        assertThat(properties.getProperty("database.password")).isEqualTo("password");
        assertThat(properties.getProperty("database.server.name")).isEqualTo("gbase8c_cdc_source");
        assertThat(properties.getProperty("plugin.name")).isEqualTo("pgoutput");
        assertThat(properties.getProperty("slot.name")).isEqualTo("flink_slot");
        assertThat(properties.getProperty("schema.include.list")).isEqualTo("public");
        assertThat(properties.getProperty("table.include.list")).isEqualTo("public.orders");
        assertThat(properties.getProperty("heartbeat.interval.ms"))
                .isEqualTo(String.valueOf(Duration.ofMinutes(5).toMillis()));
        assertThat(properties.getProperty("snapshot.mode")).isEqualTo("never");
    }

    @Test
    void shouldUseDefaultPropertyValues() throws Exception {
        DebeziumSourceFunction<String> source =
                Gbase8cSQLSource.<String>builder()
                        .hostname("localhost")
                        .database("test_db")
                        .username("user")
                        .password("password")
                        .deserializer(new JsonDebeziumDeserializationSchema())
                        .build();

        Properties properties = getProperties(source);
        assertThat(properties.getProperty("database.port")).isEqualTo("5432");
        assertThat(properties.getProperty("plugin.name")).isEqualTo("decoderbufs");
        assertThat(properties.getProperty("slot.name")).isEqualTo("flink");
        assertThat(properties.getProperty("schema.include.list")).isNull();
        assertThat(properties.getProperty("table.include.list")).isNull();
    }

    private Properties getProperties(DebeziumSourceFunction<String> source) throws Exception {
        Field propertiesField = DebeziumSourceFunction.class.getDeclaredField("properties");
        propertiesField.setAccessible(true);
        return (Properties) propertiesField.get(source);
    }
}
