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

package org.apache.flink.cdc.connectors.mysql.source.utils;

import org.apache.flink.cdc.common.schema.Selectors;

import io.debezium.relational.TableId;

import javax.annotation.Nullable;

import java.util.LinkedHashMap;
import java.util.Map;

/** Compiles the ordered snapshot filters of one source configuration. */
public final class SnapshotFilterMatcher {
    private final Map<Selectors, String> rules = new LinkedHashMap<>();

    public SnapshotFilterMatcher(Map<String, String> filters) {
        filters.forEach(
                (pattern, filter) ->
                        rules.put(
                                new Selectors.SelectorsBuilder().includeTables(pattern).build(),
                                filter));
    }

    @Nullable
    public String getSnapshotFilter(TableId tableId) {
        org.apache.flink.cdc.common.event.TableId id =
                org.apache.flink.cdc.common.event.TableId.tableId(
                        tableId.catalog(), tableId.table());
        for (Map.Entry<Selectors, String> rule : rules.entrySet()) {
            if (rule.getKey().isMatch(id)) {
                return rule.getValue();
            }
        }
        return null;
    }
}
