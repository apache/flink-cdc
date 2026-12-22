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

package io.debezium.connector.mysql;

import org.apache.flink.cdc.connectors.mysql.debezium.task.context.StatefulTaskContext;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplit;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.PreviousGtidSetEventData;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnectorConfig.GtidNewChannelPosition;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.spi.ChangeEventSource;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.debezium.util.Clock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for handling {@link EventType#PREVIOUS_GTIDS} in {@link
 * MySqlStreamingChangeEventSource}.
 */
class MySqlPreviousGtidsGapTest {

    private static final String SERVER_UUID = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
    private static final String OTHER_UUID = "4f22ab58-82db-22f2-af44-d91bb0530673";
    private static final BinlogOffset FILE_START =
            BinlogOffset.ofBinlogFilePosition("mysql-bin.000100", 0L);

    @ParameterizedTest
    @ValueSource(ints = {0, 10})
    void testPreviousGtidsEliminatesBoundaryGapAndAllowsRecoveryAfterPurge(int bufferSize)
            throws Exception {
        MySqlConnectorConfig config = createConfig(bufferSize, null, GtidNewChannelPosition.LATEST);
        String available = SERVER_UUID + ":1-350," + OTHER_UUID + ":1-50";

        List<Event> events = new ArrayList<>();
        events.add(rotateEvent("mysql-bin.000100", 4L));
        events.add(
                event(
                        EventType.PREVIOUS_GTIDS,
                        120L,
                        new EventDeserializer.EventDataWrapper(
                                new PreviousGtidSetEventData(
                                        SERVER_UUID + ":1-330:332-333,\n " + OTHER_UUID + ":1-50"),
                                null)));
        addTx(events, SERVER_UUID + ":331", 100L);
        for (long tx = 334; tx <= 340; tx++) {
            addTx(events, SERVER_UUID + ":" + tx, 100L + tx);
        }

        RunResult run = stream(config, FILE_START, true, available, events);
        String expected = SERVER_UUID + ":1-340," + OTHER_UUID + ":1-50";
        assertThat(run.checkpointGtids()).isEqualTo(expected);
        assertThat(recover(config, expected, available, SERVER_UUID + ":1-335").gtidSet())
                .isEqualTo(expected);
        assertThatThrownBy(
                        () ->
                                recover(
                                        config,
                                        SERVER_UUID + ":331-331:334-340",
                                        SERVER_UUID + ":1-350",
                                        SERVER_UUID + ":1-335"))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testSubsequentRotatePreviousGtidsDoesNotFillRuntimeGap() throws Exception {
        List<Event> events = new ArrayList<>();
        events.add(rotateEvent("mysql-bin.000100", 4L));
        events.add(previousGtidsEvent(SERVER_UUID + ":1-330:332-333"));
        addTx(events, SERVER_UUID + ":331", 100L);
        addTx(events, SERVER_UUID + ":334", 130L);
        addTx(events, SERVER_UUID + ":336", 160L);
        events.add(rotateEvent("mysql-bin.000101", 4L));
        events.add(previousGtidsEvent(SERVER_UUID + ":1-336"));

        RunResult run = streamFilePos(FILE_START, SERVER_UUID + ":1-350", events);
        assertThat(run.checkpointGtids()).isEqualTo(SERVER_UUID + ":1-334:336-336");
    }

    @Test
    void testGtidModeRecoveryIgnoresPreviousGtids() throws Exception {
        List<Event> events = new ArrayList<>();
        events.add(rotateEvent("mysql-bin.000101", 4L));
        events.add(previousGtidsEvent(SERVER_UUID + ":1-340"));
        addTx(events, SERVER_UUID + ":341", 200L);

        BinlogOffset restored =
                BinlogOffset.builder()
                        .setBinlogFilePosition("mysql-bin.000100", 500L)
                        .setGtidSet(SERVER_UUID + ":1-334:336-340")
                        .build();
        RunResult run = streamFilePos(restored, SERVER_UUID + ":1-350", events);
        assertThat(run.checkpointGtids()).isEqualTo(SERVER_UUID + ":1-334:336-341");
    }

    @Test
    void testMidFileStartupHealsOnFirstRotateAndDropsUncommittedCrashedTx() throws Exception {
        List<Event> events = new ArrayList<>();
        events.add(rotateEvent("mysql-bin.000100", 50000L));
        addTx(events, SERVER_UUID + ":333", 50010L);
        addTx(events, SERVER_UUID + ":335", 50040L);
        addTx(events, SERVER_UUID + ":336", 50070L);
        addTx(events, SERVER_UUID + ":338", 50100L);
        events.add(gtidEvent(SERVER_UUID + ":339", 50130L));
        events.add(queryEvent("BEGIN", 50140L));
        events.add(rotateEvent("mysql-bin.000101", 4L));
        events.add(previousGtidsEvent(SERVER_UUID + ":1-336:338-338"));
        events.add(rotateEvent("mysql-bin.000102", 4L));
        events.add(previousGtidsEvent(SERVER_UUID + ":1-339"));

        RunResult run =
                streamFilePos(
                        BinlogOffset.ofBinlogFilePosition("mysql-bin.000100", 50000L),
                        SERVER_UUID + ":1-350",
                        events);
        assertThat(run.checkpointGtids()).isEqualTo(SERVER_UUID + ":1-336:338-338");
        assertThat(run.offset.gtidSet()).isEqualTo(SERVER_UUID + ":1-336:338-338");
    }

    @Test
    void testDeferredPreviousGtidsKeepsAnonymousAndExcludedOnlyStreamsInFilePosMode()
            throws Exception {
        String available = OTHER_UUID + ":1-1000," + SERVER_UUID + ":1-10";
        List<Event> anonEvents =
                Arrays.asList(
                        rotateEvent("mysql-bin.000100", 4L),
                        previousGtidsEvent(OTHER_UUID + ":1-1000"),
                        queryEvent("BEGIN", 150L),
                        xidEvent(160L),
                        event(EventType.HEARTBEAT, 170L, null));

        MySqlConnectorConfig earliest =
                createConfig(0, OTHER_UUID, GtidNewChannelPosition.EARLIEST);
        RunResult anonRun = stream(earliest, FILE_START, true, available, anonEvents);
        assertThat(anonRun.offset.gtidSet()).isNull();
        assertThat(anonRun.checkpointGtids()).isNull();

        List<Event> mixedEvents = new ArrayList<>(anonEvents);
        addTx(mixedEvents, SERVER_UUID + ":1", 200L);
        GtidSet serverGtids = new GtidSet(available);
        GtidSet purged = new GtidSet("");

        RunResult earliestRun = stream(earliest, FILE_START, true, available, mixedEvents);
        assertThat(earliestRun.checkpointGtids())
                .isEqualTo(OTHER_UUID + ":1-1000," + SERVER_UUID + ":1-1");
        assertThat(earliestRun.source.filterGtidSet(earliestRun.offset, serverGtids, purged))
                .hasToString(SERVER_UUID + ":1-1");

        MySqlConnectorConfig latest = createConfig(0, OTHER_UUID, GtidNewChannelPosition.LATEST);
        RunResult latestRun = stream(latest, FILE_START, true, available, mixedEvents);
        assertThat(latestRun.source.filterGtidSet(latestRun.offset, serverGtids, purged))
                .hasToString(SERVER_UUID + ":1-1");
    }

    @Test
    void testUncommittedFirstTransactionNotMarkedCompleted() throws Exception {
        List<Event> events =
                Arrays.asList(
                        rotateEvent("mysql-bin.000100", 4L),
                        previousGtidsEvent(SERVER_UUID + ":1-330:332-333"),
                        gtidEvent(SERVER_UUID + ":331", 100L),
                        queryEvent("BEGIN", 110L));

        RunResult run = streamFilePos(FILE_START, SERVER_UUID + ":1-350", events);
        assertThat(run.checkpointGtids()).isEqualTo(SERVER_UUID + ":1-330:332-333");
        assertThat(run.offset.gtidSet()).isEqualTo(SERVER_UUID + ":1-333");
    }

    @Test
    void testEmptyPreviousGtidsDisarmsOneShotHandler() throws Exception {
        List<Event> events = new ArrayList<>();
        events.add(rotateEvent("mysql-bin.000001", 4L));
        events.add(previousGtidsEvent(""));
        addTx(events, SERVER_UUID + ":1", 100L);
        addTx(events, SERVER_UUID + ":3", 130L);
        events.add(rotateEvent("mysql-bin.000002", 4L));
        events.add(previousGtidsEvent(SERVER_UUID + ":1-3"));

        RunResult run =
                streamFilePos(
                        BinlogOffset.ofBinlogFilePosition("mysql-bin.000001", 0L),
                        SERVER_UUID + ":1-10",
                        events);
        assertThat(run.checkpointGtids()).isEqualTo(SERVER_UUID + ":1-1:3-3");
    }

    @Test
    void testGtidModeOffIgnoresPreviousGtids() throws Exception {
        List<Event> events =
                Arrays.asList(
                        rotateEvent("mysql-bin.000100", 4L),
                        previousGtidsEvent(SERVER_UUID + ":1-100"));

        RunResult run = stream(defaultConfig(), FILE_START, false, "", events);
        assertThat(run.offset.gtidSet()).isNull();
        assertThat(run.checkpointGtids()).isNull();
    }

    @ParameterizedTest
    @EnumSource(GtidNewChannelPosition.class)
    void testMidFirstNewChannelTxRecoveryPreservesRowsAndTransactions(
            GtidNewChannelPosition channelPosition) throws Exception {
        MySqlConnectorConfig config = createConfig(0, null, channelPosition);
        String availableAtFailover = OTHER_UUID + ":1-100," + SERVER_UUID + ":1-10";

        List<Event> binlog = new ArrayList<>();
        binlog.add(rotateEvent("mysql-bin.000100", 4L));
        binlog.add(previousGtidsEvent(OTHER_UUID + ":1-100"));
        addRowTx(binlog, SERVER_UUID + ":1", 200L, "B:1-row0", "B:1-row1");
        for (int tx = 2; tx <= 11; tx++) {
            addRowTx(binlog, SERVER_UUID + ":" + tx, 200L + (tx - 1) * 100L, "B:" + tx + "-row0");
        }

        AtomicReference<Map<String, Object>> checkpointOffset = new AtomicReference<>();
        AtomicReference<String> row0SourceGtid = new AtomicReference<>();
        replay(
                config,
                loadOffset(config, FILE_START.getOffset()),
                true,
                availableAtFailover,
                binlog,
                (row, offset) -> {
                    if (checkpointOffset.get() == null) {
                        checkpointOffset.set(new HashMap<>(offset.getOffset()));
                        row0SourceGtid.set(offset.getSourceInfo().getString("gtid"));
                    }
                },
                null);

        Map<String, Object> saved = checkpointOffset.get();
        assertThat(saved)
                .containsEntry("file", "mysql-bin.000100")
                .containsEntry("pos", 210L)
                .containsEntry("event", 2L)
                .containsEntry("row", 1L);
        assertThat(row0SourceGtid.get()).isEqualTo(SERVER_UUID + ":1");

        List<String> recoveredRows = new ArrayList<>();
        RunResult run2 =
                replay(
                        config,
                        loadOffset(config, saved),
                        true,
                        availableAtFailover,
                        binlog,
                        (row, offset) -> recoveredRows.add(row),
                        null);

        List<String> expectedRows = new ArrayList<>();
        expectedRows.add("B:1-row1");
        for (int tx = 2; tx <= 11; tx++) {
            expectedRows.add("B:" + tx + "-row0");
        }
        assertThat(recoveredRows).containsExactlyElementsOf(expectedRows);

        if (channelPosition == GtidNewChannelPosition.EARLIEST) {
            assertThat(saved.get(BinlogOffset.GTID_SET_KEY)).isEqualTo(OTHER_UUID + ":1-100");
            assertThat(run2.clientGtidSet).isEqualTo(OTHER_UUID + ":1-100");
        } else {
            assertThat(saved.get(BinlogOffset.GTID_SET_KEY)).isNull();
            assertThat(run2.clientGtidSet).isNull();
            assertThat(run2.clientBinlogPosition).isEqualTo(210L);
        }
    }

    @Test
    void testLatestDeferralBoundaries() throws Exception {
        String available = OTHER_UUID + ":1-100," + SERVER_UUID + ":1-10";
        MySqlConnectorConfig latest = createConfig(0, null, GtidNewChannelPosition.LATEST);

        List<String> ddlGtids = new ArrayList<>();
        replay(
                latest,
                loadOffset(latest, FILE_START.getOffset()),
                true,
                available,
                Arrays.asList(
                        rotateEvent("mysql-bin.000100", 4L),
                        previousGtidsEvent(OTHER_UUID + ":1-100"),
                        gtidEvent(SERVER_UUID + ":1", 200L),
                        queryEvent("CREATE TABLE test.t (id INT)", 210L)),
                null,
                (sql, offset) ->
                        ddlGtids.add((String) offset.getOffset().get(BinlogOffset.GTID_SET_KEY)));
        assertThat(ddlGtids).containsExactly(OTHER_UUID + ":1-100," + SERVER_UUID + ":1-1");

        List<String> postSavepointGtids = new ArrayList<>();
        RunResult savepointRun =
                replay(
                        latest,
                        loadOffset(latest, FILE_START.getOffset()),
                        true,
                        available,
                        Arrays.asList(
                                rotateEvent("mysql-bin.000100", 4L),
                                previousGtidsEvent(OTHER_UUID + ":1-100"),
                                gtidEvent(SERVER_UUID + ":1", 200L),
                                queryEvent("BEGIN", 210L),
                                queryEvent("SAVEPOINT s1", 220L),
                                tableMapEvent(1L, "test", "t", 230L),
                                writeRowsEvent(1L, 240L, "B:1-row0"),
                                xidEvent(250L)),
                        (row, offset) ->
                                postSavepointGtids.add(
                                        (String) offset.getOffset().get(BinlogOffset.GTID_SET_KEY)),
                        null);
        assertThat(postSavepointGtids).containsExactly((String) null);
        assertThat(savepointRun.checkpointGtids())
                .isEqualTo(OTHER_UUID + ":1-100," + SERVER_UUID + ":1-1");

        RunResult rollbackRun =
                stream(
                        createConfig(10, null, GtidNewChannelPosition.LATEST),
                        FILE_START,
                        true,
                        available,
                        Arrays.asList(
                                rotateEvent("mysql-bin.000100", 4L),
                                previousGtidsEvent(OTHER_UUID + ":1-100"),
                                gtidEvent(SERVER_UUID + ":1", 200L),
                                queryEvent("BEGIN", 210L),
                                queryEvent("ROLLBACK", 220L),
                                gtidEvent(SERVER_UUID + ":2", 230L)));
        assertThat(rollbackRun.checkpointGtids())
                .isEqualTo(OTHER_UUID + ":1-100," + SERVER_UUID + ":1-1");
        assertThat(rollbackRun.offset.gtidSet())
                .isEqualTo(OTHER_UUID + ":1-100," + SERVER_UUID + ":1-2");

        RunResult excludedRun =
                stream(
                        createConfig(0, SERVER_UUID, GtidNewChannelPosition.LATEST),
                        FILE_START,
                        true,
                        available,
                        Arrays.asList(
                                rotateEvent("mysql-bin.000100", 4L),
                                previousGtidsEvent(OTHER_UUID + ":1-100"),
                                gtidEvent(SERVER_UUID + ":1", 200L),
                                queryEvent("BEGIN", 210L)));
        assertThat(excludedRun.checkpointGtids()).isEqualTo(OTHER_UUID + ":1-100");
    }

    private static MySqlOffsetContext loadOffset(
            MySqlConnectorConfig config, Map<String, ?> offsetMap) {
        return new MySqlOffsetContext.Loader(config).load(offsetMap);
    }

    private static RunResult streamFilePos(
            BinlogOffset startOffset, String knownGtids, List<Event> events) throws Exception {
        return stream(defaultConfig(), startOffset, true, knownGtids, events);
    }

    private static RunResult stream(
            MySqlConnectorConfig config,
            BinlogOffset startOffset,
            boolean gtidModeEnabled,
            String knownGtidSet,
            List<Event> events)
            throws Exception {
        return replay(
                config,
                loadOffset(config, startOffset.getOffset()),
                gtidModeEnabled,
                knownGtidSet,
                events,
                null,
                null);
    }

    @SuppressWarnings("unchecked")
    private static RunResult replay(
            MySqlConnectorConfig config,
            MySqlOffsetContext offset,
            boolean gtidModeEnabled,
            String knownGtidSet,
            List<Event> events,
            BiConsumer<String, MySqlOffsetContext> rowObserver,
            BiConsumer<String, MySqlOffsetContext> ddlObserver)
            throws Exception {
        MySqlConnection connection = mock(MySqlConnection.class);
        when(connection.isGtidModeEnabled()).thenReturn(gtidModeEnabled);
        when(connection.knownGtidSet()).thenReturn(knownGtidSet);
        when(connection.purgedGtidSet()).thenReturn(new GtidSet(""));

        BinaryLogClient client = mock(BinaryLogClient.class);
        AtomicReference<String> clientGtidSet = new AtomicReference<>();
        AtomicReference<String> clientFilename = new AtomicReference<>();
        AtomicLong clientPosition = new AtomicLong();
        doAnswer(inv -> setAndNull(clientGtidSet, inv.getArgument(0)))
                .when(client)
                .setGtidSet(anyString());
        doAnswer(inv -> setAndNull(clientFilename, inv.getArgument(0)))
                .when(client)
                .setBinlogFilename(anyString());
        doAnswer(
                        inv -> {
                            clientPosition.set(inv.getArgument(0));
                            return null;
                        })
                .when(client)
                .setBinlogPosition(anyLong());

        List<BinaryLogClient.EventListener> listeners = new ArrayList<>();
        doAnswer(
                        inv -> {
                            listeners.add(inv.getArgument(0));
                            return null;
                        })
                .when(client)
                .registerEventListener(any(BinaryLogClient.EventListener.class));

        AtomicBoolean running = new AtomicBoolean(true);
        doAnswer(
                        inv -> {
                            filterEventsForClient(
                                            events,
                                            clientGtidSet.get(),
                                            clientFilename.get(),
                                            clientPosition.get())
                                    .forEach(e -> listeners.forEach(l -> l.onEvent(e)));
                            running.set(false);
                            return null;
                        })
                .when(client)
                .connect(anyLong());

        TableId testTable = new TableId("test", null, "t");
        MySqlDatabaseSchema schema = mock(MySqlDatabaseSchema.class);
        when(schema.assignTableNumber(1L, testTable)).thenReturn(true);
        when(schema.getTableId(1L)).thenReturn(testTable);
        when(schema.schemaFor(testTable)).thenReturn(mock(TableSchema.class));
        if (ddlObserver != null) {
            when(schema.parseStreamingDdl(any(), any(), any(), any(), any()))
                    .thenAnswer(
                            inv -> {
                                ddlObserver.accept(inv.getArgument(1), inv.getArgument(3));
                                return Collections.emptyList();
                            });
        }

        EventDispatcher<MySqlPartition, TableId> dispatcher = mock(EventDispatcher.class);
        if (rowObserver != null) {
            doAnswer(
                            inv -> {
                                MySqlChangeRecordEmitter emitter = inv.getArgument(2);
                                rowObserver.accept(
                                        (String) emitter.getNewColumnValues()[0],
                                        (MySqlOffsetContext) emitter.getOffset());
                                return null;
                            })
                    .when(dispatcher)
                    .dispatchDataChangeEvent(any(), any(), any());
        }

        MySqlTaskContext taskContext = mock(MySqlTaskContext.class);
        when(taskContext.getBinaryLogClient()).thenReturn(client);
        when(taskContext.getSchema()).thenReturn(schema);

        ErrorHandler errorHandler = mock(ErrorHandler.class);
        MySqlStreamingChangeEventSource source =
                new MySqlStreamingChangeEventSource(
                        config,
                        connection,
                        dispatcher,
                        errorHandler,
                        Clock.SYSTEM,
                        taskContext,
                        mock(MySqlStreamingChangeEventSourceMetrics.class));

        ChangeEventSource.ChangeEventSourceContext ctx = running::get;
        source.execute(ctx, new MySqlPartition(config.getLogicalName()), offset);
        verify(errorHandler, never()).setProducerThrowable(any());
        return new RunResult(offset, source, clientGtidSet.get(), clientPosition.get());
    }

    private static <T> Void setAndNull(AtomicReference<T> ref, T value) {
        ref.set(value);
        return null;
    }

    private static List<Event> filterEventsForClient(
            List<Event> events, String clientGtidSet, String clientFilename, long clientPosition) {
        if (clientGtidSet != null) {
            GtidSet subscribed = new GtidSet(clientGtidSet);
            List<Event> filtered = new ArrayList<>();
            boolean skipTx = false;
            for (Event event : events) {
                EventType type = event.getHeader().getEventType();
                if (type == EventType.GTID) {
                    skipTx =
                            new GtidSet(((GtidEventData) event.getData()).getGtid())
                                    .isContainedWithin(subscribed);
                } else if (type == EventType.ROTATE || type == EventType.PREVIOUS_GTIDS) {
                    skipTx = false;
                }
                if (!skipTx) {
                    filtered.add(event);
                }
            }
            return filtered;
        }
        if (clientPosition > 4L) {
            List<Event> filtered = new ArrayList<>();
            filtered.add(rotateEvent(clientFilename, clientPosition));
            boolean inInitialFile = true;
            boolean sawInitialRotate = false;
            for (Event event : events) {
                if (event.getHeader().getEventType() == EventType.ROTATE) {
                    RotateEventData rotate = (RotateEventData) event.getData();
                    if (!sawInitialRotate && clientFilename.equals(rotate.getBinlogFilename())) {
                        sawInitialRotate = true;
                        continue;
                    }
                    inInitialFile = false;
                    filtered.add(event);
                    continue;
                }
                if (!inInitialFile
                        || ((EventHeaderV4) event.getHeader()).getPosition() >= clientPosition) {
                    filtered.add(event);
                }
            }
            return filtered;
        }
        return events;
    }

    private static MySqlOffsetContext recover(
            MySqlConnectorConfig config, String checkpointGtids, String available, String purged) {
        MySqlConnection conn = mock(MySqlConnection.class);
        when(conn.knownGtidSet()).thenReturn(available);
        when(conn.purgedGtidSet()).thenReturn(new GtidSet(purged));
        when(conn.subtractGtidSet(any(GtidSet.class), any(GtidSet.class)))
                .thenAnswer(inv -> ((GtidSet) inv.getArgument(0)).subtract(inv.getArgument(1)));

        MySqlSourceConfig sourceConfig = mock(MySqlSourceConfig.class);
        when(sourceConfig.getMySqlConnectorConfig()).thenReturn(config);

        MySqlBinlogSplit split =
                new MySqlBinlogSplit(
                        "binlog-split",
                        BinlogOffset.builder()
                                .setBinlogFilePosition("mysql-bin.000100", 500L)
                                .setGtidSet(checkpointGtids)
                                .build(),
                        BinlogOffset.ofNonStopping(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        0);
        return new TestableStatefulTaskContext(sourceConfig, mock(BinaryLogClient.class), conn)
                .invokeLoadStartingOffsetState(new MySqlOffsetContext.Loader(config), split);
    }

    private static MySqlConnectorConfig defaultConfig() {
        return createConfig(0, null, GtidNewChannelPosition.EARLIEST);
    }

    private static MySqlConnectorConfig createConfig(
            int bufferSize, String gtidExcludes, GtidNewChannelPosition channelPosition) {
        Configuration.Builder builder =
                Configuration.create()
                        .with(MySqlConnectorConfig.SERVER_NAME, "test-server")
                        .with(MySqlConnectorConfig.HOSTNAME, "localhost")
                        .with(MySqlConnectorConfig.PORT, 3306)
                        .with(MySqlConnectorConfig.USER, "root")
                        .with(MySqlConnectorConfig.PASSWORD, "password")
                        .with(MySqlConnectorConfig.SERVER_ID, 5401)
                        .with(MySqlConnectorConfig.SNAPSHOT_MODE, "never")
                        .with(MySqlConnectorConfig.KEEP_ALIVE, false)
                        .with(MySqlConnectorConfig.BUFFER_SIZE_FOR_BINLOG_READER, bufferSize)
                        .with(
                                MySqlConnectorConfig.GTID_NEW_CHANNEL_POSITION,
                                channelPosition.getValue());
        if (gtidExcludes != null) {
            builder.with(MySqlConnectorConfig.GTID_SOURCE_EXCLUDES, gtidExcludes);
        }
        return new MySqlConnectorConfig(builder.build());
    }

    private static void addTx(List<Event> events, String gtid, long basePos) {
        events.add(gtidEvent(gtid, basePos));
        events.add(queryEvent("BEGIN", basePos + 10));
        events.add(xidEvent(basePos + 20));
    }

    private static void addRowTx(List<Event> events, String gtid, long basePos, String... values) {
        events.add(gtidEvent(gtid, basePos));
        events.add(queryEvent("BEGIN", basePos + 10));
        events.add(tableMapEvent(1L, "test", "t", basePos + 20));
        events.add(writeRowsEvent(1L, basePos + 30, values));
        events.add(xidEvent(basePos + 40));
    }

    private static Event event(EventType type, long position, EventData data) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        header.setTimestamp(1700000001000L);
        header.setServerId(1L);
        header.setEventLength(10L);
        header.setNextPosition(position + 10L);
        return new Event(header, data);
    }

    private static Event rotateEvent(String filename, long position) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(EventType.ROTATE);
        header.setTimestamp(0L);
        header.setServerId(1L);
        RotateEventData data = new RotateEventData();
        data.setBinlogFilename(filename);
        data.setBinlogPosition(position);
        return new Event(header, data);
    }

    private static Event previousGtidsEvent(String gtidSet) {
        return event(EventType.PREVIOUS_GTIDS, 120L, new PreviousGtidSetEventData(gtidSet));
    }

    private static Event gtidEvent(String gtid, long position) {
        GtidEventData data = new GtidEventData();
        data.setGtid(gtid);
        return event(EventType.GTID, position, data);
    }

    private static Event queryEvent(String sql, long position) {
        QueryEventData data = new QueryEventData();
        data.setSql(sql);
        return event(EventType.QUERY, position, data);
    }

    private static Event tableMapEvent(long tableId, String db, String table, long position) {
        TableMapEventData data = new TableMapEventData();
        data.setTableId(tableId);
        data.setDatabase(db);
        data.setTable(table);
        return event(EventType.TABLE_MAP, position, data);
    }

    private static Event writeRowsEvent(long tableId, long position, String... values) {
        WriteRowsEventData data = new WriteRowsEventData();
        data.setTableId(tableId);
        List<Serializable[]> rows = new ArrayList<>();
        for (String value : values) {
            rows.add(new Serializable[] {value});
        }
        data.setRows(rows);
        return event(EventType.WRITE_ROWS, position, data);
    }

    private static Event xidEvent(long position) {
        return event(EventType.XID, position, new XidEventData());
    }

    private static class RunResult {
        final MySqlOffsetContext offset;
        final MySqlStreamingChangeEventSource source;
        final String clientGtidSet;
        final long clientBinlogPosition;

        RunResult(
                MySqlOffsetContext offset,
                MySqlStreamingChangeEventSource source,
                String clientGtidSet,
                long clientBinlogPosition) {
            this.offset = offset;
            this.source = source;
            this.clientGtidSet = clientGtidSet;
            this.clientBinlogPosition = clientBinlogPosition;
        }

        String checkpointGtids() {
            return (String) offset.getOffset().get(BinlogOffset.GTID_SET_KEY);
        }
    }

    private static class TestableStatefulTaskContext extends StatefulTaskContext {
        TestableStatefulTaskContext(
                MySqlSourceConfig sourceConfig,
                BinaryLogClient binaryLogClient,
                MySqlConnection connection) {
            super(sourceConfig, binaryLogClient, connection);
        }

        MySqlOffsetContext invokeLoadStartingOffsetState(
                OffsetContext.Loader<MySqlOffsetContext> loader, MySqlSplit mySqlSplit) {
            return loadStartingOffsetState(loader, mySqlSplit);
        }
    }
}
