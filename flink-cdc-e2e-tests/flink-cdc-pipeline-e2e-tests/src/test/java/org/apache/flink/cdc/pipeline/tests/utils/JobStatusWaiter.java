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

package org.apache.flink.cdc.pipeline.tests.utils;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.time.Deadline;
import org.apache.flink.runtime.client.JobStatusMessage;
import org.apache.flink.table.api.ValidationException;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Bounded job-state polling shared by the pipeline test environment. */
public final class JobStatusWaiter {

    private JobStatusWaiter() {}

    public static void waitUntil(
            Supplier<CompletableFuture<Collection<JobStatusMessage>>> jobs,
            @Nullable JobID jobId,
            Duration timeout,
            JobStatus expectedStatus) {
        Deadline deadline = Deadline.fromNow(timeout);
        JobStatus lastStatus = null;
        Exception lastError = null;
        while (deadline.hasTimeLeft()) {
            Collection<JobStatusMessage> messages;
            try {
                messages =
                        jobs.get()
                                .get(
                                        Math.min(
                                                TimeUnit.SECONDS.toNanos(10),
                                                deadline.timeLeft().toNanos()),
                                        TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ValidationException("Interrupted while waiting for job " + jobId, e);
            } catch (Exception e) {
                lastError = e;
                messages = null;
            }
            if (messages != null) {
                for (JobStatusMessage message : messages) {
                    if (jobId != null && !jobId.equals(message.getJobId())) {
                        continue;
                    }
                    lastStatus = message.getJobState();
                    if (lastStatus == expectedStatus) {
                        return;
                    }
                    if (lastStatus.isTerminalState()) {
                        throw new ValidationException(
                                String.format(
                                        "Job %s (%s) reached %s while waiting for %s",
                                        message.getJobName(),
                                        message.getJobId(),
                                        lastStatus,
                                        expectedStatus));
                    }
                    // The overload without a JobID follows the first listed job.
                    break;
                }
            }
            try {
                if (deadline.hasTimeLeft()) {
                    TimeUnit.NANOSECONDS.sleep(
                            Math.min(
                                    TimeUnit.MILLISECONDS.toNanos(100),
                                    deadline.timeLeft().toNanos()));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ValidationException("Interrupted while waiting for job " + jobId, e);
            }
        }
        throw new ValidationException(
                String.format(
                        "Timed out after %s waiting for job %s to reach %s; last status: %s",
                        timeout, jobId, expectedStatus, lastStatus),
                lastError);
    }
}
