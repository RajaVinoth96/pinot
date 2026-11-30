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
package org.apache.pinot.perf;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.utils.CrcUtils;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.OptionsBuilder;


/// Measures the cost of the segment disk CRC check: [CrcUtils#computeCrcFromDisk] reads every segment file with direct
/// I/O, bypassing the page cache, which is the extra work a commit or download pays when the check is enabled.
/// [CrcUtils#computeCrc] reads the same files through the page cache and is the baseline (right after a segment is
/// written its pages are still cached, so this is mostly CPU).
///
/// The cost depends only on the number of bytes read, so the segment is modeled as a directory of files with random
/// content: one large file like `columns.psf` plus small ones like `index_map` and `metadata.properties`. The
/// directory is written once per trial and read on every invocation.
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(1)
@Warmup(iterations = 2)
@Measurement(iterations = 10)
public class BenchmarkSegmentDiskCrc {
  private static final File ROOT_DIR = new File(FileUtils.getTempDirectory(), "BenchmarkSegmentDiskCrc");
  private static final int CHUNK_SIZE = 1 << 20;

  /// Total size of the segment directory in MiB.
  @Param({"256", "1024"})
  int _segmentSizeMb;

  private File _segmentDir;

  @Setup(Level.Trial)
  public void setUp()
      throws IOException {
    FileUtils.deleteQuietly(ROOT_DIR);
    _segmentDir = new File(ROOT_DIR, "segment_" + _segmentSizeMb + "MiB");
    SplittableRandom random = new SplittableRandom(42);
    byte[] chunk = new byte[CHUNK_SIZE];
    File columnsFile = new File(_segmentDir, "columns.psf");
    FileUtils.forceMkdir(_segmentDir);
    try (FileOutputStream output = new FileOutputStream(columnsFile)) {
      for (int i = 0; i < _segmentSizeMb; i++) {
        random.nextBytes(chunk);
        output.write(chunk);
      }
      output.getFD().sync();
    }
    byte[] small = new byte[4321];
    random.nextBytes(small);
    FileUtils.writeByteArrayToFile(new File(_segmentDir, "index_map"), small);
    FileUtils.writeByteArrayToFile(new File(_segmentDir, "metadata.properties"), small);
  }

  @TearDown(Level.Trial)
  public void tearDown() {
    FileUtils.deleteQuietly(ROOT_DIR);
  }

  @Benchmark
  public long crcFromPageCache()
      throws IOException {
    return CrcUtils.computeCrc(_segmentDir);
  }

  @Benchmark
  public long crcFromDisk()
      throws IOException {
    return CrcUtils.computeCrcFromDisk(_segmentDir);
  }

  public static void main(String[] args)
      throws Exception {
    new Runner(new OptionsBuilder().include(BenchmarkSegmentDiskCrc.class.getSimpleName()).build()).run();
  }
}
