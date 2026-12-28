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

package org.apache.flink.cdc.common.test.utils;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for JDBC database readiness. */
class JdbcProxyTest {

    @Test
    void waitsForConnectionAndQueryReadiness() throws Exception {
        JdbcResources starting = new JdbcResources(false);
        JdbcResources ready = new JdbcResources(true);

        AtomicInteger attempts = new AtomicInteger();
        Callable<Connection> connectionFactory =
                () -> {
                    switch (attempts.incrementAndGet()) {
                        case 1:
                            throw new SQLNonTransientConnectionException(
                                    "Port is open but handshake is not ready");
                        case 2:
                            return starting.connection;
                        default:
                            return ready.connection;
                    }
                };

        JdbcProxy.waitForDatabase(connectionFactory, Duration.ofSeconds(5));

        assertThat(attempts.get()).isEqualTo(3);
        assertThat(starting.closedResources.get()).isEqualTo(2);
        assertThat(ready.closedResources.get()).isEqualTo(3);
    }

    @Test
    void propagatesNonSqlFailuresWithoutRetry() {
        IllegalStateException failure = new IllegalStateException("Invalid test configuration");
        AtomicInteger attempts = new AtomicInteger();

        assertThatThrownBy(
                        () ->
                                JdbcProxy.waitForDatabase(
                                        () -> {
                                            attempts.incrementAndGet();
                                            throw failure;
                                        },
                                        Duration.ofSeconds(5)))
                .isSameAs(failure);
        assertThat(attempts.get()).isEqualTo(1);
    }

    private static class JdbcResources {
        private final AtomicInteger closedResources = new AtomicInteger();
        private final Connection connection;

        private JdbcResources(boolean queryReady) {
            ResultSet result = proxy(ResultSet.class, null, queryReady);
            Statement statement = proxy(Statement.class, result, queryReady);
            connection = proxy(Connection.class, statement, queryReady);
        }

        private <T> T proxy(Class<T> type, Object child, boolean queryReady) {
            return type.cast(
                    Proxy.newProxyInstance(
                            type.getClassLoader(),
                            new Class<?>[] {type},
                            (proxy, method, args) -> {
                                switch (method.getName()) {
                                    case "close":
                                        closedResources.incrementAndGet();
                                        return null;
                                    case "createStatement":
                                        return child;
                                    case "executeQuery":
                                        assertThat(args[0]).isEqualTo("SELECT 1");
                                        if (!queryReady) {
                                            throw new SQLException("SQL service is still starting");
                                        }
                                        return child;
                                    case "next":
                                        return true;
                                    case "getInt":
                                        return 1;
                                    default:
                                        throw new UnsupportedOperationException(method.getName());
                                }
                            }));
        }
    }
}
