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

import com.google.common.base.Preconditions;
import java.io.DataInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.segment.local.utils.CrcUtils;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Checks that a segment's files, read back from the storage device with direct I/O, match the segment's recorded
/// CRC.
///
/// It is meant to run right after a segment is built for commit or downloaded and synced. At that point the OS page
/// cache still holds the bytes Pinot wrote, so a normal read would return them even if the device stored something
/// else; reading with direct I/O returns what the device holds.
///
/// Stateless and thread-safe.
public final class SegmentDiskCrcVerifier {
  private static final Logger LOGGER = LoggerFactory.getLogger(SegmentDiskCrcVerifier.class);

  private SegmentDiskCrcVerifier() {
  }

  /// Compares the CRC of the segment files read from disk with `expectedCrc`.
  /// @param indexDir the segment directory
  /// @param expectedCrc the CRC recorded for the segment (from ZK or `creation.meta`); a negative value means none
  /// @return `false` if the CRC read from disk differs from `expectedCrc`, `true` if it matches or cannot be checked
  ///         (no recorded CRC, or the file system does not support direct I/O)
  /// @throws IOException if a segment file cannot be read
  public static boolean verify(File indexDir, long expectedCrc, String tableNameWithType, String segmentName,
      ServerMetrics serverMetrics)
      throws IOException {
    if (expectedCrc < 0) {
      LOGGER.info("Skipping disk CRC check for segment: {} of table: {} as it has no recorded CRC", segmentName,
          tableNameWithType);
      return true;
    }
    long diskCrc;
    try {
      diskCrc = CrcUtils.computeCrcFromDisk(indexDir);
    } catch (UnsupportedOperationException e) {
      LOGGER.warn("Skipping disk CRC check for segment: {} of table: {}: {}", segmentName, tableNameWithType,
          e.getMessage());
      return true;
    }
    if (diskCrc == expectedCrc) {
      return true;
    }
    LOGGER.error("CRC read from disk: {} does not match the expected CRC: {} for segment: {} of table: {} in: {}",
        diskCrc, expectedCrc, segmentName, tableNameWithType, indexDir);
    serverMetrics.addMeteredTableValue(tableNameWithType, ServerMeter.SEGMENT_DISK_CRC_MISMATCH, 1);
    return false;
  }

  /// Reads the segment CRC recorded in the segment's `creation.meta` file.
  public static long readCrcFromCreationMeta(File indexDir)
      throws IOException {
    File creationMetaFile = SegmentDirectoryPaths.findCreationMetaFile(indexDir);
    Preconditions.checkState(creationMetaFile != null, "Failed to find file: %s under index directory: %s",
        V1Constants.SEGMENT_CREATION_META, indexDir);
    try (DataInputStream input = new DataInputStream(new FileInputStream(creationMetaFile))) {
      return input.readLong();
    }
  }
}
