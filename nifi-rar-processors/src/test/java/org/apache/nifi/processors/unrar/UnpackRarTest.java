/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.nifi.processors.unrar;

import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UnpackRarTest {

    private TestRunner testRunner;

    @BeforeEach
    void setUp() {
        testRunner = TestRunners.newTestRunner(UnpackRar.class);
    }

    static boolean testArchiveExists() {
        return UnpackRarTest.class.getResourceAsStream("/test-archive.rar") != null;
    }

    static boolean platformSupported() {
        String osArch = System.getProperty("os.arch");
        String osName = System.getProperty("os.name");
        // sevenzipjbinding doesn't have macOS ARM64 support
        if (osName.toLowerCase().contains("mac") && "aarch64".equals(osArch)) {
            System.out.println("Skipping test: sevenzipjbinding has no native support for macOS ARM64");
            return false;
        }
        return true;
    }

    static boolean canRunArchiveTest() {
        return testArchiveExists() && platformSupported();
    }

    @Test
    @EnabledIf("canRunArchiveTest")
    void testUnpackRarArchive() throws IOException {
        try (InputStream rarStream = getClass().getResourceAsStream("/test-archive.rar")) {
            assertNotNull(rarStream, "Test RAR archive not found. See README for creation instructions.");

            testRunner.enqueue(rarStream);
            testRunner.run();

            testRunner.assertTransferCount(UnpackRar.REL_SUCCESS, 2);
            testRunner.assertTransferCount(UnpackRar.REL_ORIGINAL, 1);
            testRunner.assertTransferCount(UnpackRar.REL_FAILURE, 0);

            final List<MockFlowFile> successFiles = testRunner.getFlowFilesForRelationship(UnpackRar.REL_SUCCESS);
            assertEquals(2, successFiles.size());

            // Verify fragment attributes are set
            for (MockFlowFile ff : successFiles) {
                assertNotNull(ff.getAttribute("fragment.identifier"));
                assertNotNull(ff.getAttribute("fragment.index"));
                assertEquals("2", ff.getAttribute("fragment.count"));
                assertNotNull(ff.getAttribute("segment.original.filename"));
                assertTrue(ff.getAttribute("filename").endsWith(".csv"));
            }

            // Verify filenames match actual archive contents
            final List<String> filenames = successFiles.stream()
                    .map(ff -> ff.getAttribute("filename"))
                    .sorted()
                    .toList();
            assertEquals(List.of("locations.csv", "people.csv"), filenames);
        }
    }

    @Test
    void testEmptyInput() {
        testRunner.enqueue(new byte[0]);
        testRunner.run();

        testRunner.assertTransferCount(UnpackRar.REL_SUCCESS, 0);
        testRunner.assertTransferCount(UnpackRar.REL_FAILURE, 1);
    }

    @Test
    void testInvalidArchive() {
        testRunner.enqueue("This is not a RAR archive".getBytes());
        testRunner.run();

        testRunner.assertTransferCount(UnpackRar.REL_SUCCESS, 0);
        testRunner.assertTransferCount(UnpackRar.REL_FAILURE, 1);
    }
}
