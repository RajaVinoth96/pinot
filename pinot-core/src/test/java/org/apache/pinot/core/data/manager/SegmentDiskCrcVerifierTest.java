/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pinot.core.data.manager;

import java.io.DataOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.segment.local.utils.CrcUtils;
import org.apache.pinot.segment.spi.V1Constants;
import org.mockito.MockedStatic;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


public class SegmentDiskCrcVerifierTest {
  private static final File INDEX_DIR = new File(FileUtils.getTempDirectory(), "SegmentDiskCrcVerifierTest");
  private static final String TABLE_NAME = "testTable_OFFLINE";
  private static final String SEGMENT_NAME = "testSegment";

  @BeforeMethod
  public void setUp()
      throws IOException {
    FileUtils.deleteDirectory(INDEX_DIR);
    FileUtils.writeStringToFile(new File(INDEX_DIR, "columns.psf"), "segment data", "UTF-8");
  }

  @AfterMethod
  public void tearDown()
      throws IOException {
    FileUtils.deleteDirectory(INDEX_DIR);
  }

  @Test
  public void testMatchingCrc()
      throws IOException {
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    long crc = CrcUtils.computeCrc(INDEX_DIR);
    assertTrue(SegmentDiskCrcVerifier.verify(INDEX_DIR, crc, TABLE_NAME, SEGMENT_NAME, serverMetrics));
    verify(serverMetrics, never()).addMeteredTableValue(anyString(), eq(ServerMeter.SEGMENT_DISK_CRC_MISMATCH),
        anyLong());
  }

  @Test
  public void testMismatchingCrcIsReported()
      throws IOException {
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    long crc = CrcUtils.computeCrc(INDEX_DIR);
    assertFalse(SegmentDiskCrcVerifier.verify(INDEX_DIR, crc + 1, TABLE_NAME, SEGMENT_NAME, serverMetrics));
    verify(serverMetrics).addMeteredTableValue(TABLE_NAME, ServerMeter.SEGMENT_DISK_CRC_MISMATCH, 1);
  }

  @Test
  public void testNoRecordedCrcIsNotChecked()
      throws IOException {
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    assertTrue(SegmentDiskCrcVerifier.verify(INDEX_DIR, Long.MIN_VALUE, TABLE_NAME, SEGMENT_NAME, serverMetrics));
  }

  @Test
  public void testDirectIoNotSupportedIsNotChecked()
      throws IOException {
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    try (MockedStatic<CrcUtils> crcUtils = mockStatic(CrcUtils.class)) {
      crcUtils.when(() -> CrcUtils.computeCrcFromDisk(INDEX_DIR))
          .thenThrow(new UnsupportedOperationException("Direct I/O is not supported"));
      assertTrue(SegmentDiskCrcVerifier.verify(INDEX_DIR, 1L, TABLE_NAME, SEGMENT_NAME, serverMetrics));
    }
    verify(serverMetrics, never()).addMeteredTableValue(anyString(), eq(ServerMeter.SEGMENT_DISK_CRC_MISMATCH),
        anyLong());
  }

  @Test
  public void testReadCrcFromCreationMeta()
      throws IOException {
    try (DataOutputStream output = new DataOutputStream(
        new FileOutputStream(new File(INDEX_DIR, V1Constants.SEGMENT_CREATION_META)))) {
      output.writeLong(12345L);
      output.writeLong(System.currentTimeMillis());
    }
    assertEquals(SegmentDiskCrcVerifier.readCrcFromCreationMeta(INDEX_DIR), 12345L);
  }
}
