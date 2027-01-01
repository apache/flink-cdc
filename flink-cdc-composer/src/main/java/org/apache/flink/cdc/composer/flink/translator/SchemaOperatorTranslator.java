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

package org.apache.flink.cdc.composer.flink.translator;

import org.apache.flink.cdc.common.annotation.Internal;
import org.apache.flink.cdc.common.annotation.VisibleForTesting;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.pipeline.ExistingTableSchemaExpansionMode;
import org.apache.flink.cdc.common.pipeline.RouteMode;
import org.apache.flink.cdc.common.pipeline.SchemaChangeBehavior;
import org.apache.flink.cdc.common.route.RouteRule;
import org.apache.flink.cdc.common.sink.MetadataApplier;
import org.apache.flink.cdc.common.utils.Preconditions;
import org.apache.flink.cdc.composer.definition.RouteDef;
import org.apache.flink.cdc.runtime.operators.schema.regular.BatchSchemaOperator;
import org.apache.flink.cdc.runtime.operators.schema.regular.SchemaOperator;
import org.apache.flink.cdc.runtime.operators.schema.regular.SchemaOperatorFactory;
import org.apache.flink.cdc.runtime.partitioning.PartitioningEvent;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Translator used to build {@link SchemaOperator} for schema event process. */
@Internal
public class SchemaOperatorTranslator {

    private static final Logger LOG = LoggerFactory.getLogger(SchemaOperatorTranslator.class);

    private final SchemaChangeBehavior schemaChangeBehavior;
    private final ExistingTableSchemaExpansionMode existingTableSchemaExpansionMode;
    private final String schemaOperatorUid;
    private final Duration rpcTimeOut;
    private final String timezone;

    public SchemaOperatorTranslator(
            SchemaChangeBehavior schemaChangeBehavior,
            String schemaOperatorUid,
            Duration rpcTimeOut,
            String timezone) {
        this(
                schemaChangeBehavior,
                ExistingTableSchemaExpansionMode.DISABLED,
                schemaOperatorUid,
                rpcTimeOut,
                timezone);
    }

    public SchemaOperatorTranslator(
            SchemaChangeBehavior schemaChangeBehavior,
            ExistingTableSchemaExpansionMode existingTableSchemaExpansionMode,
            String schemaOperatorUid,
            Duration rpcTimeOut,
            String timezone) {
        this.schemaChangeBehavior = schemaChangeBehavior;
        this.existingTableSchemaExpansionMode = existingTableSchemaExpansionMode;
        this.schemaOperatorUid = schemaOperatorUid;
        this.rpcTimeOut = rpcTimeOut;
        this.timezone = timezone;
    }

    @VisibleForTesting
    public DataStream<Event> translateRegular(
            DataStream<Event> input,
            int parallelism,
            MetadataApplier metadataApplier,
            List<RouteDef> routes) {
        return translateRegular(
                input, parallelism, false, metadataApplier, routes, RouteMode.ALL_MATCH);
    }

    @VisibleForTesting
    public DataStream<Event> translateRegular(
            DataStream<Event> input,
            int parallelism,
            boolean isBatchMode,
            MetadataApplier metadataApplier,
            List<RouteDef> routes) {
        return translateRegular(
                input, parallelism, isBatchMode, metadataApplier, routes, RouteMode.ALL_MATCH);
    }

    public DataStream<Event> translateRegular(
            DataStream<Event> input,
            int parallelism,
            boolean isBatchMode,
            MetadataApplier metadataApplier,
            List<RouteDef> routes,
            RouteMode routeMode) {

        return translateRegular(
                input, parallelism, isBatchMode, metadataApplier, routes, routeMode, null);
    }

    /**
     * Translates the regular schema operator. The schema coordinator drops the schema state of
     * tables that are not in {@code capturedTables} when it restores its state. A {@code null} set
     * means the data source cannot tell which tables it captures, and nothing is dropped.
     */
    public DataStream<Event> translateRegular(
            DataStream<Event> input,
            int parallelism,
            boolean isBatchMode,
            MetadataApplier metadataApplier,
            List<RouteDef> routes,
            RouteMode routeMode,
            @Nullable Set<TableId> capturedTables) {

        return isBatchMode
                ? addRegularSchemaBatchOperator(
                        input, parallelism, metadataApplier, routes, routeMode, timezone)
                : addRegularSchemaOperator(
                        input,
                        parallelism,
                        metadataApplier,
                        routes,
                        routeMode,
                        schemaChangeBehavior,
                        timezone,
                        capturedTables);
    }

    public DataStream<Event> translateDistributed(
            DataStream<PartitioningEvent> input,
            int parallelism,
            MetadataApplier metadataApplier,
            List<RouteDef> routes,
            RouteMode routeMode) {
        return addDistributedSchemaOperator(
                input,
                parallelism,
                metadataApplier,
                routes,
                routeMode,
                schemaChangeBehavior,
                timezone);
    }

    @Deprecated
    public String getSchemaOperatorUid() {
        return schemaOperatorUid;
    }

    private DataStream<Event> addRegularSchemaOperator(
            DataStream<Event> input,
            int parallelism,
            MetadataApplier metadataApplier,
            List<RouteDef> routes,
            RouteMode routeMode,
            SchemaChangeBehavior schemaChangeBehavior,
            String timezone,
            @Nullable Set<TableId> capturedTables) {
        List<RouteRule> routingRules = new ArrayList<>();
        for (RouteDef route : routes) {
            routingRules.add(
                    new RouteRule(
                            route.getSourceTable(),
                            route.getSinkTable(),
                            route.getReplaceSymbol().orElse(null)));
        }
        SingleOutputStreamOperator<Event> stream =
                input.transform(
                        "SchemaOperator",
                        new EventTypeInfo(),
                        new SchemaOperatorFactory(
                                metadataApplier,
                                routingRules,
                                routeMode,
                                rpcTimeOut,
                                schemaChangeBehavior,
                                existingTableSchemaExpansionMode,
                                timezone,
                                capturedTables));
        stream.uid(schemaOperatorUid).setParallelism(parallelism);
        return stream;
    }

    private DataStream<Event> addRegularSchemaBatchOperator(
            DataStream<Event> input,
            int parallelism,
            MetadataApplier metadataApplier,
            List<RouteDef> routes,
            RouteMode routeMode,
            String timezone) {
        // Existing target table schema expansion is only wired into the streaming schema
        // operators, so a batch pipeline keeps the sink's original schema handling.
        if (existingTableSchemaExpansionMode != ExistingTableSchemaExpansionMode.DISABLED) {
            LOG.warn(
                    "Existing target table schema expansion is not supported in batch mode, but "
                            + "mode {} was configured. The option is ignored and the sink's "
                            + "original schema handling applies.",
                    existingTableSchemaExpansionMode);
        }
        List<RouteRule> routingRules = new ArrayList<>();
        for (RouteDef route : routes) {
            routingRules.add(
                    new RouteRule(
                            route.getSourceTable(),
                            route.getSinkTable(),
                            route.getReplaceSymbol().orElse(null)));
        }
        SingleOutputStreamOperator<Event> stream =
                input.transform(
                        "SchemaBatchOperator",
                        new EventTypeInfo(),
                        new BatchSchemaOperator(
                                routingRules, routeMode, metadataApplier, timezone));
        stream.uid(schemaOperatorUid).setParallelism(parallelism);
        return stream;
    }

    private DataStream<Event> addDistributedSchemaOperator(
            DataStream<PartitioningEvent> input,
            int parallelism,
            MetadataApplier metadataApplier,
            List<RouteDef> routes,
            RouteMode routeMode,
            SchemaChangeBehavior schemaChangeBehavior,
            String timezone) {
        Preconditions.checkArgument(
                schemaChangeBehavior == SchemaChangeBehavior.LENIENT
                        || schemaChangeBehavior == SchemaChangeBehavior.IGNORE
                        || schemaChangeBehavior == SchemaChangeBehavior.EXCEPTION,
                "Schema change behavior %s is not supported because you're trying to compose a "
                        + "pipeline with distributed topology, where data records from different partitions needs to "
                        + "be combined together.\n"
                        + "Use `LENIENT` mode to evolve downstream schema while keep all upstream data fields intact.\n"
                        + "Use `IGNORE` to get a static schema view and ignore any upstream schema changes.\n"
                        + "Use `EXCEPTION` to report error immediately as upstream schema changes are unacceptable.",
                schemaChangeBehavior);
        List<RouteRule> routingRules = new ArrayList<>();
        for (RouteDef route : routes) {
            routingRules.add(
                    new RouteRule(
                            route.getSourceTable(),
                            route.getSinkTable(),
                            route.getReplaceSymbol().orElse(null)));
        }
        return input.transform(
                        "SchemaMapper",
                        new EventTypeInfo(),
                        new org.apache.flink.cdc.runtime.operators.schema.distributed
                                .SchemaOperatorFactory(
                                metadataApplier,
                                routingRules,
                                routeMode,
                                rpcTimeOut,
                                schemaChangeBehavior,
                                existingTableSchemaExpansionMode,
                                timezone))
                .uid(schemaOperatorUid)
                .setParallelism(parallelism);
    }
}
