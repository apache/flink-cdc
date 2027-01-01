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

package org.apache.flink.cdc.connectors.mysql.debezium;

import io.debezium.jdbc.JdbcConnection;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * A transaction that holds the metadata locks of the tables it reads until it ends, so their
 * schemas cannot change in the meantime. With READ COMMITTED, every query sees the changes that
 * were committed before it.
 */
public class ReadCommittedTransaction implements AutoCloseable {

    private final Connection connection;
    private final boolean autoCommit;
    private boolean ended;

    public ReadCommittedTransaction(JdbcConnection jdbc) throws SQLException {
        this.connection = jdbc.connection();
        this.autoCommit = connection.getAutoCommit();
        try (Statement statement = connection.createStatement()) {
            // without SESSION, the isolation level is only used for the next transaction
            statement.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
        }
        connection.setAutoCommit(false);
    }

    /** Ends the transaction and releases the metadata locks. */
    @Override
    public void close() throws SQLException {
        if (!ended) {
            ended = true;
            connection.rollback();
            connection.setAutoCommit(autoCommit);
        }
    }
}
