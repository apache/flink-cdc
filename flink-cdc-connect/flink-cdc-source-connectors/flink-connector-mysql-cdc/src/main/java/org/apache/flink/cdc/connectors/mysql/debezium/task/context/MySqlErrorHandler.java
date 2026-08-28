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

package org.apache.flink.cdc.connectors.mysql.debezium.task.context;

import org.apache.flink.cdc.connectors.mysql.debezium.task.context.exception.SchemaOutOfSyncException;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;

import io.debezium.DebeziumException;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.mysql.MySqlConnector;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlTaskContext;
import io.debezium.pipeline.ErrorHandler;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.kafka.connect.errors.ConnectException;

import java.util.regex.Pattern;

/**
 * A subclass implementation of {@link ErrorHandler} which filter some {@link DebeziumException}, we
 * use this class instead of {@link io.debezium.connector.mysql.MySqlErrorHandler}.
 */
public class MySqlErrorHandler extends ErrorHandler {
    // Debezium <= 2.4 only detected a stale schema deep inside TableSchemaBuilder, which raised a
    // ConnectException ending with this text. Debezium 2.5 additionally validates the row size
    // against the known schema up-front and raises a DebeziumException matching the pattern below.
    private static final String SCHEMA_OUT_OF_SYNC_MSG_SUFFIX =
            "internal schema representation is probably out of sync with real database schema";
    private static final Pattern COLUMN_SIZE_MISMATCH_MSG_PATTERN =
            Pattern.compile(
                    "Error processing row in .+, internal schema size \\d+, but row size \\d+");

    private final MySqlSourceConfig sourceConfig;

    public MySqlErrorHandler(
            MySqlConnectorConfig mySqlConnectorConfig,
            ChangeEventQueue<?> queue,
            MySqlTaskContext context,
            MySqlSourceConfig sourceConfig) {
        super(MySqlConnector.class, mySqlConnectorConfig, queue, null);
        this.sourceConfig = sourceConfig;
    }

    @Override
    public void setProducerThrowable(Throwable producerThrowable) {
        if (isSchemaOutOfSyncException(producerThrowable)) {
            super.setProducerThrowable(
                    new SchemaOutOfSyncException(
                            "Internal schema representation is probably out of sync with real database schema. "
                                    + "The reason could be that the table schema was changed after the starting "
                                    + "binlog offset, which is not supported when startup mode is set to "
                                    + sourceConfig.getStartupOptions().startupMode,
                            producerThrowable));
            return;
        }

        super.setProducerThrowable(producerThrowable);
    }

    private boolean isSchemaOutOfSyncException(Throwable t) {
        if (!sourceConfig.getStartupOptions().isStreamOnly()) {
            return false;
        }
        Throwable rootCause = ExceptionUtils.getRootCause(t);
        if (rootCause == null || rootCause.getMessage() == null) {
            return false;
        }
        String message = rootCause.getMessage();
        if (rootCause instanceof ConnectException
                && message.endsWith(SCHEMA_OUT_OF_SYNC_MSG_SUFFIX)) {
            return true;
        }
        return rootCause instanceof DebeziumException
                && COLUMN_SIZE_MISMATCH_MSG_PATTERN.matcher(message).find();
    }
}
