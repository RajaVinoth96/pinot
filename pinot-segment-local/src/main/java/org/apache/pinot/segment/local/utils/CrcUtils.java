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
package org.apache.pinot.segment.local.utils;

import com.google.common.base.Preconditions;
import com.sun.nio.file.ExtendedOpenOption;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.zip.Adler32;
import java.util.zip.Checksum;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.memory.CleanerUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


@SuppressWarnings("Duplicates")
public class CrcUtils {
  private CrcUtils() {
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(CrcUtils.class);
  private static final int BUFFER_SIZE = 65536;
  private static final int DIRECT_IO_BUFFER_SIZE = 1 << 20;
  private static final String CRC_FILE_EXTENSTION = ".crc";
  private static final List<String> DATA_FILE_EXTENSIONS = Arrays.asList(".fwd", ".dict");


  public static long computeCrc(File indexDir) throws IOException {
    List<File> allNormalFiles = new ArrayList<>();
    collectFiles(indexDir, allNormalFiles, false);
    Collections.sort(allNormalFiles);
    return crcForFiles(allNormalFiles);
  }

  /// Computes the same CRC as [#computeCrc] (same files, same order, same checksum), but reads every file with direct
  /// I/O (`O_DIRECT`) so the bytes come from the storage device instead of the OS page cache.
  ///
  /// Right after a segment is written, the page cache still holds the bytes Pinot wrote, so a normal read returns them
  /// even if the device stored something else. Comparing this value with the CRC recorded for the segment detects bytes
  /// that are wrong on the device.
  /// @param indexDir the segment directory
  /// @return the CRC of the segment files as read from the storage device
  /// @throws UnsupportedOperationException if the file system does not support direct I/O
  /// @throws IOException if a file cannot be read
  public static long computeCrcFromDisk(File indexDir)
      throws IOException {
    List<File> allNormalFiles = new ArrayList<>();
    collectFiles(indexDir, allNormalFiles, false);
    Collections.sort(allNormalFiles);

    Checksum checksum = new Adler32();
    ByteBuffer allocated = null;
    try {
      ByteBuffer buffer = null;
      int blockSize = 0;
      for (File file : allNormalFiles) {
        Path path = file.toPath();
        FileChannel channel;
        try {
          channel = FileChannel.open(path, StandardOpenOption.READ, ExtendedOpenOption.DIRECT);
        } catch (UnsupportedOperationException | IOException e) {
          throw new UnsupportedOperationException("Direct I/O is not supported for file: " + file, e);
        }
        try (FileChannel directChannel = channel) {
          if (buffer == null) {
            // Direct I/O needs the buffer address, the file offset and the read length aligned to the block size. The
            // read length, 1 MiB, is a multiple of any power-of-two block size up to 1 MiB; the extra block leaves
            // room to start the buffer at an aligned address.
            blockSize = Math.toIntExact(Files.getFileStore(path).getBlockSize());
            allocated = ByteBuffer.allocateDirect(DIRECT_IO_BUFFER_SIZE + blockSize);
            buffer = allocated.alignedSlice(blockSize);
          }
          long position = 0;
          while (true) {
            buffer.clear().limit(DIRECT_IO_BUFFER_SIZE);
            int numBytesRead = directChannel.read(buffer, position);
            if (numBytesRead <= 0) {
              break;
            }
            buffer.flip();
            checksum.update(buffer);
            position += numBytesRead;
            if (numBytesRead % blockSize != 0) {
              // A partial block is only returned at the end of the file.
              break;
            }
          }
        }
      }
    } finally {
      if (allocated != null) {
        CleanerUtil.cleanQuietly(allocated);
      }
    }
    long crc = checksum.getValue();
    LOGGER.info("Computed crc from disk = {}, based on files {}", crc, allNormalFiles);
    return crc;
  }

  public static long computeDataCrc(File indexDir) throws IOException {
    List<File> dataFiles = new ArrayList<>();
    collectFiles(indexDir, dataFiles, true);
    Collections.sort(dataFiles);
    return crcForFiles(dataFiles);
  }

  /// Helper method to get files in the directory to later compute CRC for them.
  ///
  /// NOTE: do not include the segment creation meta file.
  /// @param dir the directory to collect files from
  /// @param files the list to add collected files to
  /// @param dataFilesOnly if true, only collect data files (.fwd, .dict); if false, collect all normal files
  private static void collectFiles(File dir, List<File> files, boolean dataFilesOnly) {
    File[] dirFiles = dir.listFiles();
    Preconditions.checkNotNull(dirFiles);
    for (File file : dirFiles) {
      if (file.isFile()) {
        String fileName = file.getName();
        // Certain file systems, e.g. HDFS will create .crc files when perform data copy.
        // We should ignore both SEGMENT_CREATION_META and generated '.crc' files.
        if (!fileName.equals(V1Constants.SEGMENT_CREATION_META) && !fileName.endsWith(CRC_FILE_EXTENSTION)) {
          if (dataFilesOnly) {
            // Only add data files
            if (isDataFile(fileName)) {
              files.add(file);
            }
          } else {
            // Add all normal files
            files.add(file);
          }
        }
      } else {
        collectFiles(file, files, dataFilesOnly);
      }
    }
  }

  /// Determines if a file is considered a "Data File" (one of ".fwd", ".dict" file types).
  private static boolean isDataFile(String fileName) {
    for (String ext : DATA_FILE_EXTENSIONS) {
      if (fileName.endsWith(ext)) {
        return true;
      }
    }
    return false;
  }

  private static long crcForFiles(List<File> filesToComputeCrc) throws IOException {
    byte[] buffer = new byte[BUFFER_SIZE];
    Checksum checksum = new Adler32();

    for (File file : filesToComputeCrc) {
      try (InputStream input = new FileInputStream(file)) {
        int len;
        while ((len = input.read(buffer)) > 0) {
          checksum.update(buffer, 0, len);
        }
        if (LOGGER.isDebugEnabled()) {
          LOGGER.debug("Updated crc = {}, based on file {} of length {}", checksum.getValue(), file, file.length());
        }
      }
    }
    long crc = checksum.getValue();
    LOGGER.info("Computed crc = {}, based on files {}", crc, filesToComputeCrc);
    return crc;
  }
}
