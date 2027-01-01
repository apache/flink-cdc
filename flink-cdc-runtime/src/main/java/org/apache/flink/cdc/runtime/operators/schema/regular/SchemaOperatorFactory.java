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

package org.apache.flink.cdc.runtime.operators.schema.regular;

import org.apache.flink.cdc.common.annotation.Internal;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.pipeline.ExistingTableSchemaExpansionMode;
import org.apache.flink.cdc.common.pipeline.RouteMode;
import org.apache.flink.cdc.common.pipeline.SchemaChangeBehavior;
import org.apache.flink.cdc.common.route.RouteRule;
import org.apache.flink.cdc.common.sink.MetadataApplier;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.streaming.api.operators.CoordinatedOperatorFactory;
import org.apache.flink.streaming.api.operators.OneInputStreamOperatorFactory;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.List;
import java.util.Set;

/** Factory to create {@link SchemaOperator}. */
@Internal
public class SchemaOperatorFactory extends SimpleOperatorFactory<Event>
        implements CoordinatedOperatorFactory<Event>, OneInputStreamOperatorFactory<Event, Event> {

    private static final long serialVersionUID = 1L;

    private final MetadataApplier metadataApplier;
    private final List<RouteRule> routingRules;
    private final RouteMode routeMode;
    private final SchemaChangeBehavior schemaChangeBehavior;
    private final ExistingTableSchemaExpansionMode existingTableSchemaExpansionMode;
    private final Duration rpcTimeout;
    @Nullable private final Set<TableId> capturedTables;

    public SchemaOperatorFactory(
            MetadataApplier metadataApplier,
            List<RouteRule> routingRules,
            RouteMode routeMode,
            Duration rpcTimeout,
            SchemaChangeBehavior schemaChangeBehavior,
            String timezone) {
        this(
                metadataApplier,
                routingRules,
                routeMode,
                rpcTimeout,
                schemaChangeBehavior,
                ExistingTableSchemaExpansionMode.DISABLED,
                timezone);
    }

    public SchemaOperatorFactory(
            MetadataApplier metadataApplier,
            List<RouteRule> routingRules,
            RouteMode routeMode,
            Duration rpcTimeout,
            SchemaChangeBehavior schemaChangeBehavior,
            ExistingTableSchemaExpansionMode existingTableSchemaExpansionMode,
            String timezone) {
        this(
                metadataApplier,
                routingRules,
                routeMode,
                rpcTimeout,
                schemaChangeBehavior,
                existingTableSchemaExpansionMode,
                timezone,
                null);
    }

    public SchemaOperatorFactory(
            MetadataApplier metadataApplier,
            List<RouteRule> routingRules,
            RouteMode routeMode,
            Duration rpcTimeout,
            SchemaChangeBehavior schemaChangeBehavior,
            ExistingTableSchemaExpansionMode existingTableSchemaExpansionMode,
            String timezone,
            @Nullable Set<TableId> capturedTables) {
        super(
                new SchemaOperator(
                        routingRules, routeMode, rpcTimeout, schemaChangeBehavior, timezone));
        this.metadataApplier = metadataApplier;
        this.routingRules = routingRules;
        this.routeMode = routeMode;
        this.schemaChangeBehavior = schemaChangeBehavior;
        this.existingTableSchemaExpansionMode = existingTableSchemaExpansionMode;
        this.rpcTimeout = rpcTimeout;
        this.capturedTables = capturedTables;
    }

    @Override
    public OperatorCoordinator.Provider getCoordinatorProvider(
            String operatorName, OperatorID operatorID) {
        return new SchemaCoordinatorProvider(
                operatorID,
                operatorName,
                metadataApplier,
                routingRules,
                routeMode,
                schemaChangeBehavior,
                existingTableSchemaExpansionMode,
                rpcTimeout,
                capturedTables);
    }
}
