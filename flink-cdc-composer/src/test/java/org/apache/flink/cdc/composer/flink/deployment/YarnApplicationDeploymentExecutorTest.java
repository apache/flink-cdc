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

package org.apache.flink.cdc.composer.flink.deployment;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.FileNotFoundException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link YarnApplicationDeploymentExecutor}. */
class YarnApplicationDeploymentExecutorTest {

    private static final String CONNECTOR_JAR = "flink-cdc-pipeline-connector-mysql-3.6.0.jar";

    // ------------------------------------------------------------------
    // Line parsing from the running jar's name
    // ------------------------------------------------------------------

    @Test
    void testParseFlinkLineFromSuffixedJarName() {
        assertThat(
                        YarnApplicationDeploymentExecutor.parseFlinkLineFromJarName(
                                "flink-cdc-dist-3.6.0-1.20.jar"))
                .isEqualTo("1.20");
        assertThat(
                        YarnApplicationDeploymentExecutor.parseFlinkLineFromJarName(
                                "flink-cdc-dist-3.8.0-2.2.jar"))
                .isEqualTo("2.2");
    }

    @Test
    void testParseFlinkLineFromUnsuffixedJarNameYieldsNull() {
        // Unsuffixed development build.
        assertThat(
                        YarnApplicationDeploymentExecutor.parseFlinkLineFromJarName(
                                "flink-cdc-dist-3.8-SNAPSHOT.jar"))
                .isNull();
        // Dist jars predating the per-line version-suffix releases.
        assertThat(
                        YarnApplicationDeploymentExecutor.parseFlinkLineFromJarName(
                                "flink-cdc-dist-3.5.0.jar"))
                .isNull();
    }

    @Test
    void testParseFlinkLineFromUnidentifiableJarNameFails() {
        assertThatThrownBy(
                        () ->
                                YarnApplicationDeploymentExecutor.parseFlinkLineFromJarName(
                                        "flink-cdc-composer-3.8-SNAPSHOT.jar"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Yarn application deployment requires the dist jar");
        assertThatThrownBy(
                        () ->
                                YarnApplicationDeploymentExecutor.parseFlinkLineFromJarName(
                                        "random.jar"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Yarn application deployment requires the dist jar");
    }

    // ------------------------------------------------------------------
    // Lookup without a line: legacy name matching (null line)
    // ------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(
            strings = {
                "flink-cdc-dist-3.5.0.jar",
                "flink-cdc-dist-3.7-SNAPSHOT.jar",
                // Binaries released since 3.6.0 carry a Flink line suffix.
                "flink-cdc-dist-3.6.0-1.20.jar",
                "flink-cdc-dist-3.7.0-2.0.jar"
            })
    void testFindDistJarWhateverVersionItCarries(String distJarName, @TempDir Path libDir)
            throws Exception {
        Files.createFile(libDir.resolve(distJarName));
        // Connector jars share the same directory and must not be picked up.
        Files.createFile(libDir.resolve(CONNECTOR_JAR));
        // A directory named like the dist jar must not be picked up either.
        Files.createDirectory(libDir.resolve("flink-cdc-dist-directory.jar"));

        assertThat(YarnApplicationDeploymentExecutor.getFlinkCDCDistJar(toFlinkPath(libDir), null))
                .endsWith(distJarName);
    }

    @Test
    void testDistJarNotFoundWithoutLine(@TempDir Path libDir) throws Exception {
        Files.createFile(libDir.resolve(CONNECTOR_JAR));

        assertThatThrownBy(
                        () ->
                                YarnApplicationDeploymentExecutor.getFlinkCDCDistJar(
                                        toFlinkPath(libDir), null))
                .isInstanceOf(FileNotFoundException.class)
                .hasMessageContaining("Failed to fetch Flink CDC dist jar");
    }

    // ------------------------------------------------------------------
    // Lookup with a line: exact matching with loud failures
    // ------------------------------------------------------------------

    @Test
    void testFindExactDistJarByFlinkLine(@TempDir Path libDir) throws Exception {
        Files.createFile(libDir.resolve("flink-cdc-dist-3.8.0-1.20.jar"));
        Files.createFile(libDir.resolve("flink-cdc-dist-3.8.0-2.2.jar"));
        Files.createFile(libDir.resolve(CONNECTOR_JAR));

        assertThat(YarnApplicationDeploymentExecutor.getFlinkCDCDistJar(toFlinkPath(libDir), "2.2"))
                .endsWith("flink-cdc-dist-3.8.0-2.2.jar");
    }

    @Test
    void testMismatchedFlinkLineFails(@TempDir Path libDir) throws Exception {
        Files.createFile(libDir.resolve("flink-cdc-dist-3.8.0-1.20.jar"));

        assertThatThrownBy(
                        () ->
                                YarnApplicationDeploymentExecutor.getFlinkCDCDistJar(
                                        toFlinkPath(libDir), "2.2"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("built for other Flink lines")
                .hasMessageContaining("flink-cdc-dist-3.8.0-1.20.jar");
    }

    @Test
    void testAmbiguousDistJarsForFlinkLineFails(@TempDir Path libDir) throws Exception {
        Files.createFile(libDir.resolve("flink-cdc-dist-3.8.0-2.2.jar"));
        Files.createFile(libDir.resolve("flink-cdc-dist-3.7.0-2.2.jar"));

        assertThatThrownBy(
                        () ->
                                YarnApplicationDeploymentExecutor.getFlinkCDCDistJar(
                                        toFlinkPath(libDir), "2.2"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Multiple Flink CDC dist jars for Flink 2.2");
    }

    @Test
    void testNoSuffixedJarsFallBackToLegacyMatch(@TempDir Path libDir) throws Exception {
        Files.createFile(libDir.resolve("flink-cdc-dist-3.8-SNAPSHOT.jar"));

        assertThat(YarnApplicationDeploymentExecutor.getFlinkCDCDistJar(toFlinkPath(libDir), "2.2"))
                .endsWith("flink-cdc-dist-3.8-SNAPSHOT.jar");
    }

    @Test
    void testDistJarNotFoundWithLine(@TempDir Path libDir) throws Exception {
        Files.createFile(libDir.resolve(CONNECTOR_JAR));

        assertThatThrownBy(
                        () ->
                                YarnApplicationDeploymentExecutor.getFlinkCDCDistJar(
                                        toFlinkPath(libDir), "2.2"))
                .isInstanceOf(FileNotFoundException.class)
                .hasMessageContaining("Failed to fetch Flink CDC dist jar");
    }

    private static org.apache.flink.core.fs.Path toFlinkPath(Path path) {
        return new org.apache.flink.core.fs.Path(path.toUri());
    }
}
