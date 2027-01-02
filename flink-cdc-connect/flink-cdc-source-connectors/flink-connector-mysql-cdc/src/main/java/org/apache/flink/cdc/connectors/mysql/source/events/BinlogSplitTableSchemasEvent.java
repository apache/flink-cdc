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

package org.apache.flink.cdc.connectors.mysql.source.events;

import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.cdc.connectors.mysql.source.enumerator.MySqlSourceEnumerator;
import org.apache.flink.cdc.connectors.mysql.source.reader.MySqlSourceReader;

import javax.annotation.Nullable;

import java.util.List;

/**
 * The {@link SourceEvent} that {@link MySqlSourceEnumerator} sends to {@link MySqlSourceReader}
 * with a group of the schemas of the tables with a snapshot.
 */
public class BinlogSplitTableSchemasEvent implements SourceEvent {

    private static final long serialVersionUID = 1L;

    private final String splitId;

    /** See {@link BinlogSplitTableSchemasRequestEvent}. */
    @Nullable private final String previousTable;

    /** Serialized table schemas in the order of their tables, one element per table. */
    private final List<byte[]> tableSchemas;

    private final boolean isLastGroup;

    /** See {@link BinlogSplitMetaAssembledEvent}. */
    private final long binlogAssignmentGeneration;

    public BinlogSplitTableSchemasEvent(
            String splitId,
            @Nullable String previousTable,
            List<byte[]> tableSchemas,
            boolean isLastGroup,
            long binlogAssignmentGeneration) {
        this.splitId = splitId;
        this.previousTable = previousTable;
        this.tableSchemas = tableSchemas;
        this.isLastGroup = isLastGroup;
        this.binlogAssignmentGeneration = binlogAssignmentGeneration;
    }

    public String getSplitId() {
        return splitId;
    }

    @Nullable
    public String getPreviousTable() {
        return previousTable;
    }

    public List<byte[]> getTableSchemas() {
        return tableSchemas;
    }

    public boolean isLastGroup() {
        return isLastGroup;
    }

    public long getBinlogAssignmentGeneration() {
        return binlogAssignmentGeneration;
    }
}
