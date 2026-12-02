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

package org.apache.flink.cdc.connectors.postgres.testutils;

import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.connector.postgresql.connection.ServerInfo.ReplicaIdentity;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.relational.TableId;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.util.Collections;
import java.util.List;

/** A connection that supplies replica identity metadata without connecting to PostgreSQL. */
public class TestingPostgresConnection extends PostgresConnection {
    private final ReplicaIdentity identity;
    private final List<String> primaryKeys;
    private int validationCount;

    public TestingPostgresConnection(ReplicaIdentity identity) {
        this(identity, Collections.singletonList("id"));
    }

    public TestingPostgresConnection(ReplicaIdentity identity, List<String> primaryKeys) {
        super(
                JdbcConfiguration.adapt(
                        Configuration.create()
                                .with("hostname", "localhost")
                                .with("port", 5432)
                                .build()),
                "test");
        this.identity = identity;
        this.primaryKeys = primaryKeys;
    }

    @Override
    public synchronized Connection connection() {
        return (Connection)
                Proxy.newProxyInstance(
                        Connection.class.getClassLoader(),
                        new Class<?>[] {Connection.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("getMetaData")) {
                                return null;
                            }
                            throw new UnsupportedOperationException(method.getName());
                        });
    }

    @Override
    public List<String> readPrimaryKeyNames(DatabaseMetaData metadata, TableId tableId) {
        return primaryKeys;
    }

    @Override
    public ReplicaIdentity readReplicaIdentityInfo(TableId tableId) {
        validationCount++;
        return identity;
    }

    public int getValidationCount() {
        return validationCount;
    }
}
