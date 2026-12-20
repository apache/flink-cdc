/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file distributed with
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

package org.apache.flink.streaming.runtime.operators.sink;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeService;
import org.apache.flink.streaming.runtime.tasks.StreamTask;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;

/**
 * Compatibility adapter for the Flink 2.x line: gives flink-cdc main code access to the
 * package-private {@code SinkWriterOperator}, keeping the reflection inside the compatibility
 * layer. This class must stay in the same package as {@code SinkWriterOperator} so the type is
 * visible at compile time; each Flink generation carries its own copy in its common module,
 * compiled against that generation.
 *
 * <p>The package-private surface is accessed reflectively on purpose: in a cluster this adapter is
 * loaded by the user-code classloader while {@code SinkWriterOperator} comes from Flink's system
 * classloader, so the two classes live in different runtime packages and direct bytecode access
 * would fail with an {@code IllegalAccessError}. Reflective {@code setAccessible} bridges the
 * classloader boundary; flink-cdc main code itself holds no reflection.
 */
@Internal
public class SinkWriterOperatorAdapter {

    private SinkWriterOperatorAdapter() {}

    /**
     * Creates a {@code SinkWriterOperator} with the Flink 2.x 4-argument constructor. The {@code
     * StreamOperatorParameters} argument may be null, matching the legacy reflective fallback path
     * this adapter replaces.
     */
    @SuppressWarnings("unchecked")
    public static <InputT, CommT>
            AbstractStreamOperator<CommittableMessage<CommT>> createWriterOperator(
                    Sink<InputT> sink,
                    ProcessingTimeService processingTimeService,
                    MailboxExecutor mailboxExecutor) {
        try {
            Constructor<?> constructor =
                    SinkWriterOperator.class.getDeclaredConstructor(
                            StreamOperatorParameters.class,
                            Sink.class,
                            ProcessingTimeService.class,
                            MailboxExecutor.class);
            constructor.setAccessible(true);
            return (AbstractStreamOperator<CommittableMessage<CommT>>)
                    constructor.newInstance(null, sink, processingTimeService, mailboxExecutor);
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException("Failed to create SinkWriterOperator", e);
        }
    }

    /**
     * Sets up the wrapped writer operator. The raw casts bridge the operator's own type parameter,
     * which the adapter hides from callers.
     */
    public static void setupWriterOperator(
            AbstractStreamOperator<?> operator,
            StreamTask<?, ?> containingTask,
            StreamConfig config,
            Output<?> output) {
        if (!(operator instanceof SinkWriterOperator)) {
            throw new IllegalStateException(
                    "Expected a SinkWriterOperator but got: " + operator.getClass().getName());
        }
        try {
            Method setupMethod =
                    AbstractStreamOperator.class.getDeclaredMethod(
                            "setup", StreamTask.class, StreamConfig.class, Output.class);
            setupMethod.setAccessible(true);
            setupMethod.invoke(operator, containingTask, config, output);
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException("Failed to invoke setup on SinkWriterOperator", e);
        }
    }

    /**
     * Returns the writer operator's inner {@link SinkWriter}. The field is private in {@code
     * SinkWriterOperator} with no accessor, so this remains a localized reflection read inside the
     * compatibility layer.
     */
    public static <InputT> SinkWriter<InputT> getSinkWriter(AbstractStreamOperator<?> operator) {
        try {
            Field sinkWriterField = SinkWriterOperator.class.getDeclaredField("sinkWriter");
            sinkWriterField.setAccessible(true);
            return (SinkWriter<InputT>) sinkWriterField.get(operator);
        } catch (IllegalAccessException | NoSuchFieldException e) {
            throw new RuntimeException("Failed to get sinkWriter from SinkWriterOperator", e);
        }
    }
}
