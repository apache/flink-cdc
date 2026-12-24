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

package org.apache.flink.cdc.connectors.starrocks.sink.utils;

import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;

import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Test source that emits the first {@code recoveryIndex} events, fails itself once a checkpoint
 * covering these events has completed, and emits the remaining events after the job has been
 * restarted from that checkpoint. When {@code replaySchemaChangeEvents} is true, the schema change
 * events emitted before the restart are replayed first after the restart, like a CDC source does,
 * so that the schema operator learns the schemas again.
 */
public class RecoveryTestSource extends RichParallelSourceFunction<Event>
        implements CheckpointedFunction, CheckpointListener {

    private static final long serialVersionUID = 1L;

    /** Provides the events on every run. It is serialized with the source. */
    public interface EventProvider extends Serializable {
        List<Event> getEvents();
    }

    private final EventProvider eventProvider;

    private final int recoveryIndex;

    private final boolean replaySchemaChangeEvents;

    private transient ListState<Integer> cursorState;
    private transient Map<Long, Integer> checkpointCursors;
    private transient volatile boolean checkpointCompleted;
    private transient boolean restored;

    private volatile boolean running = true;
    private int cursor;

    public RecoveryTestSource(
            EventProvider eventProvider, int recoveryIndex, boolean replaySchemaChangeEvents) {
        this.eventProvider = eventProvider;
        this.recoveryIndex = recoveryIndex;
        this.replaySchemaChangeEvents = replaySchemaChangeEvents;
    }

    @Override
    public void run(SourceFunction.SourceContext<Event> context) throws Exception {
        List<Event> events = eventProvider.getEvents();
        emit(context, events, recoveryIndex);
        if (!restored) {
            while (running && !checkpointCompleted) {
                Thread.sleep(10L);
            }
            throw new IllegalStateException("Injected failure after a completed checkpoint");
        }
        if (replaySchemaChangeEvents) {
            for (Event event : events.subList(0, recoveryIndex)) {
                if (event instanceof SchemaChangeEvent) {
                    synchronized (context.getCheckpointLock()) {
                        context.collect(event);
                    }
                }
            }
        }
        emit(context, events, events.size());
    }

    private void emit(
            SourceFunction.SourceContext<Event> context, List<Event> events, int end) {
        while (running && cursor < end) {
            synchronized (context.getCheckpointLock()) {
                context.collect(events.get(cursor));
                cursor++;
            }
        }
    }

    @Override
    public void cancel() {
        running = false;
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        cursorState.update(Collections.singletonList(cursor));
        checkpointCursors.put(context.getCheckpointId(), cursor);
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        cursorState =
                context.getOperatorStateStore()
                        .getListState(new ListStateDescriptor<>("event-cursor", Types.INT));
        checkpointCursors = new HashMap<>();
        for (Integer restoredCursor : cursorState.get()) {
            cursor = restoredCursor;
        }
        restored = context.isRestored();
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        Integer checkpointCursor = checkpointCursors.remove(checkpointId);
        if (checkpointCursor != null && checkpointCursor == recoveryIndex) {
            checkpointCompleted = true;
        }
    }
}
