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

package org.apache.flink.cdc.pipeline.tests.stage2;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.cdc.pipeline.tests.utils.JobStatusWaiter;
import org.apache.flink.runtime.client.JobStatusMessage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests bounded status polling with and without a submitted job ID. */
class JobStatusWaiterITCase {
    private static final JobID JOB_ID = new JobID();
    private static final Duration TIMEOUT = Duration.ofMillis(200);

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void acceptsExpectedTerminalState(boolean targeted) {
        JobStatusWaiter.waitUntil(
                jobs(JobStatus.FINISHED), targeted ? JOB_ID : null, TIMEOUT, JobStatus.FINISHED);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rejectsUnexpectedTerminalState(boolean targeted) {
        assertThatThrownBy(
                        () ->
                                JobStatusWaiter.waitUntil(
                                        jobs(JobStatus.FAILED),
                                        targeted ? JOB_ID : null,
                                        TIMEOUT,
                                        JobStatus.FINISHED))
                .hasMessageContaining(JOB_ID.toString())
                .hasMessageContaining("reached FAILED while waiting for FINISHED");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rejectsUnfinishedJobAtTimeout(boolean targeted) {
        assertThatThrownBy(
                        () ->
                                JobStatusWaiter.waitUntil(
                                        jobs(JobStatus.RUNNING),
                                        targeted ? JOB_ID : null,
                                        TIMEOUT,
                                        JobStatus.FINISHED))
                .hasMessageContaining("Timed out")
                .hasMessageContaining("last status: RUNNING");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rejectsMissingJobAtTimeout(boolean targeted) {
        assertThatThrownBy(
                        () ->
                                JobStatusWaiter.waitUntil(
                                        () ->
                                                CompletableFuture.completedFuture(
                                                        Collections.emptyList()),
                                        targeted ? JOB_ID : null,
                                        TIMEOUT,
                                        JobStatus.RUNNING))
                .hasMessageContaining("Timed out")
                .hasMessageContaining("last status: null");
    }

    @Test
    void ignoresOtherJobsWhenTargeted() {
        JobStatusWaiter.waitUntil(
                () ->
                        CompletableFuture.completedFuture(
                                Arrays.asList(
                                        new JobStatusMessage(
                                                new JobID(), "other", JobStatus.FAILED, 0),
                                        new JobStatusMessage(
                                                JOB_ID, "target", JobStatus.FINISHED, 0))),
                JOB_ID,
                TIMEOUT,
                JobStatus.FINISHED);
    }

    @Test
    void boundsUnresponsiveStatusRequests() {
        assertThatThrownBy(
                        () ->
                                JobStatusWaiter.waitUntil(
                                        CompletableFuture::new, JOB_ID, TIMEOUT, JobStatus.RUNNING))
                .hasMessageContaining("Timed out")
                .hasCauseInstanceOf(TimeoutException.class);
    }

    @Test
    void retainsStatusRequestFailure() {
        IllegalStateException failure = new IllegalStateException("REST endpoint unavailable");
        CompletableFuture<Collection<JobStatusMessage>> response = new CompletableFuture<>();
        response.completeExceptionally(failure);
        assertThatThrownBy(
                        () ->
                                JobStatusWaiter.waitUntil(
                                        () -> response, JOB_ID, TIMEOUT, JobStatus.RUNNING))
                .hasMessageContaining("Timed out")
                .hasRootCause(failure);
    }

    @Test
    void preservesInterruption() {
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(
                            () ->
                                    JobStatusWaiter.waitUntil(
                                            CompletableFuture::new,
                                            JOB_ID,
                                            TIMEOUT,
                                            JobStatus.RUNNING))
                    .hasMessageContaining("Interrupted");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    private static Supplier<CompletableFuture<Collection<JobStatusMessage>>> jobs(
            JobStatus status) {
        return () ->
                CompletableFuture.completedFuture(
                        Collections.singletonList(
                                new JobStatusMessage(JOB_ID, "test-job", status, 0)));
    }
}
