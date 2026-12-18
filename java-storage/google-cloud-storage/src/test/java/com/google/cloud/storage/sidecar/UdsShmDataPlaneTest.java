/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.storage.sidecar;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutures;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.OAuth2Credentials;
import com.google.cloud.ReadChannel;
import com.google.cloud.WriteChannel;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BlobReadSession;
import com.google.cloud.storage.RangeSpec;
import com.google.cloud.storage.ReadProjectionConfigs;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.sidecar.benchmark.WorkloadResult;
import com.google.cloud.storage.sidecar.proto.CreateSessionRequest;
import com.google.cloud.storage.sidecar.proto.CreateSessionResponse;
import com.google.cloud.storage.sidecar.proto.Empty;
import com.google.cloud.storage.sidecar.proto.GcsCoreGrpc;
import com.google.cloud.storage.sidecar.proto.PingRequest;
import com.google.cloud.storage.sidecar.proto.PingResponse;
import com.google.cloud.storage.sidecar.proto.SessionRef;
import com.google.cloud.storage.sidecar.proto.StatsRequest;
import com.google.cloud.storage.sidecar.proto.StatsResponse;
import com.google.cloud.storage.sidecar.proto.WriteObjectResponse;
import com.google.cloud.storage.sidecar.proto.WriteRequest;
import com.google.protobuf.ByteString;
import com.google.storage.v2.BidiReadObjectRequest;
import com.google.storage.v2.BidiReadObjectResponse;
import com.google.storage.v2.ChecksummedData;
import com.google.storage.v2.ObjectRangeData;
import com.google.storage.v2.ReadRange;
import com.google.storage.v2.StorageGrpc;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollServerDomainSocketChannel;
import io.grpc.netty.shaded.io.netty.channel.unix.DomainSocketAddress;
import io.grpc.netty.shaded.io.netty.util.concurrent.DefaultThreadFactory;
import io.grpc.stub.StreamObserver;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Assume;
import org.junit.Test;

/**
 * Phase 3 verification tests for the {@code <socket>.data} Linux {@code memfd} SHM lane pool,
 * Tier 2 raw UDS fallback, Tier 1 gRPC bypass, cancellation, zero-copy writes, and PSS telemetry.
 */
public class UdsShmDataPlaneTest {

  private static final int MIB = 1024 * 1024;

  @Test
  public void dataPlaneModeParsingAndProcPssTelemetryWork() {
    String prev = System.getProperty("uds.dataplane");
    try {
      System.clearProperty("uds.dataplane");
      assertThat(UdsDataPlaneClient.Mode.fromSystemProperty())
          .isEqualTo(UdsDataPlaneClient.Mode.AUTO);

      System.setProperty("uds.dataplane", "shm");
      assertThat(UdsDataPlaneClient.Mode.fromSystemProperty())
          .isEqualTo(UdsDataPlaneClient.Mode.SHM);

      System.setProperty("uds.dataplane", "uds");
      assertThat(UdsDataPlaneClient.Mode.fromSystemProperty())
          .isEqualTo(UdsDataPlaneClient.Mode.UDS);

      System.setProperty("uds.dataplane", "grpc");
      assertThat(UdsDataPlaneClient.Mode.fromSystemProperty())
          .isEqualTo(UdsDataPlaneClient.Mode.GRPC);

      System.setProperty("uds.dataplane", "invalid");
      assertThrows(IllegalArgumentException.class, UdsDataPlaneClient.Mode::fromSystemProperty);
    } finally {
      if (prev == null) {
        System.clearProperty("uds.dataplane");
      } else {
        System.setProperty("uds.dataplane", prev);
      }
    }

    WorkloadResult.ProcessSnapshot snap =
        WorkloadResult.ProcessSnapshot.capture(Optional.<UdsStorage>empty(), false);
    assertThat(snap.dataPlane).isEqualTo("native");
    if (Files.isReadable(Paths.get("/proc/self/smaps_rollup"))) {
      assertThat(snap.jvmPssBytes).isGreaterThan(0L);
    }
  }

  @Test
  public void zeroCopyWritePumpPreservesDistinctPayloadsWhenCallerMutatesBufferImmediately()
      throws Exception {
    CapturingWriteRuntime server = new CapturingWriteRuntime();
    int frameSize = 512 * 1024;
    int frameCount = 8;

    try (UdsStorage uds =
        UdsStorage.newBuilder(syntheticOptions(UdsTransport.JSON))
            .setTransport(UdsTransport.JSON)
            .setServerRuntime(server)
            .build()) {
      // 1. Heap ByteBuffer mutated immediately after every write() call.
      byte[] reusableHeap = new byte[frameSize];
      try (WriteChannel wch = uds.writer(BlobInfo.newBuilder("bkt", "heap-reuse.bin").build())) {
        for (int i = 0; i < frameCount; i++) {
          Arrays.fill(reusableHeap, (byte) (i + 1));
          ByteBuffer bb = ByteBuffer.wrap(reusableHeap);
          while (bb.hasRemaining()) {
            wch.write(bb);
          }
          // Immediately clobber the caller array after write() returns!
          Arrays.fill(reusableHeap, (byte) 0xEE);
        }
      }
      byte[] heapReceived = server.lastPayload();
      assertThat(heapReceived.length).isEqualTo(frameSize * frameCount);
      for (int i = 0; i < frameCount; i++) {
        byte expected = (byte) (i + 1);
        int base = i * frameSize;
        assertThat(heapReceived[base]).isEqualTo(expected);
        assertThat(heapReceived[base + frameSize / 2]).isEqualTo(expected);
        assertThat(heapReceived[base + frameSize - 1]).isEqualTo(expected);
      }

      // 2. Direct ByteBuffer mutated immediately after every write() call.
      ByteBuffer reusableDirect = ByteBuffer.allocateDirect(frameSize);
      byte[] tmp = new byte[frameSize];
      byte[] clobber = new byte[frameSize];
      Arrays.fill(clobber, (byte) 0xDD);
      try (WriteChannel wch = uds.writer(BlobInfo.newBuilder("bkt", "direct-reuse.bin").build())) {
        for (int i = 0; i < frameCount; i++) {
          Arrays.fill(tmp, (byte) (0x40 + i));
          reusableDirect.clear();
          reusableDirect.put(tmp);
          reusableDirect.flip();
          while (reusableDirect.hasRemaining()) {
            wch.write(reusableDirect);
          }
          // Immediately clobber the direct buffer after write() returns!
          reusableDirect.clear();
          reusableDirect.put(clobber);
        }
      }
      byte[] directReceived = server.lastPayload();
      assertThat(directReceived.length).isEqualTo(frameSize * frameCount);
      for (int i = 0; i < frameCount; i++) {
        byte expected = (byte) (0x40 + i);
        int base = i * frameSize;
        assertThat(directReceived[base]).isEqualTo(expected);
        assertThat(directReceived[base + frameSize / 2]).isEqualTo(expected);
        assertThat(directReceived[base + frameSize - 1]).isEqualTo(expected);
      }
    }
  }

  @Test
  public void sidecarGrpcShm16Mib2Mib8KibBypassRawFallbackAndLaneOverflow() throws Exception {
    String sidecarBin = System.getProperty("uds.sidecar.bin", "");
    Assume.assumeFalse(
        "Pass -Duds.sidecar.bin=.../gcs-core-server to run live SHM gRPC test",
        sidecarBin.isEmpty());
    Assume.assumeTrue("gcs-core-server must exist", Files.isRegularFile(Paths.get(sidecarBin)));

    final int objectSize = 16 * MIB;
    final byte[] fixture = buildPatternBytes(objectSize);
    final AtomicInteger perChunkDelayMs = new AtomicInteger(0);

    MockBidiReadGrpcServer mockGcs = new MockBidiReadGrpcServer(fixture, perChunkDelayMs);
    mockGcs.start();
    try {
      String endpoint = "http://127.0.0.1:" + mockGcs.port();

      // 1. Default 2 GiB (256 x 2 x 4 MiB) SHM pool: WL5 16 MiB (4 ping-pong slots), WL2 2 MiB,
      //    and WL4 8 KiB Tier 1 gRPC bypass.
      String sockShm = UdsServerRuntime.newUniqueSocketPath();
      try (UdsStorage uds =
          UdsStorage.newBuilder(syntheticOptions(UdsTransport.GRPC))
              .setDriverMode(DriverMode.SIDECAR)
              .setTransport(UdsTransport.GRPC)
              .setServerRuntime(new SidecarServerRuntime(sidecarBin, sockShm, 4, endpoint))
              .setDataPlaneMode(UdsDataPlaneClient.Mode.SHM)
              .build()) {
        assertThat(uds.getActiveDataPlane()).isEqualTo("shm");
        UdsShmPool pool = uds.getDataPlaneClient().shmPool();
        assertThat(pool).isNotNull();
        assertThat(pool.totalSize()).isEqualTo(256L * 2L * 4L * MIB);
        assertThat(pool.availableLanes()).isEqualTo(256);

        BlobId blobId = BlobId.of("zonal-bkt", "bench-16mib.bin");
        try (BlobReadSession session = uds.blobReadSession(blobId).get(10, TimeUnit.SECONDS)) {
          // 16 MiB read (4 x 4 MiB ping-pong SHM rounds)
          byte[] full16 =
              session
                  .readAs(
                      ReadProjectionConfigs.asFutureBytes()
                          .withRangeSpec(RangeSpec.of(0L, objectSize)))
                  .get(15, TimeUnit.SECONDS);
          assertThat(full16.length).isEqualTo(objectSize);
          assertPatternMatches(full16, 0);
          assertThat(uds.getDataPlaneClient().shmReadCount()).isEqualTo(1L);
          assertThat(uds.getDataPlaneClient().rawReadCount()).isEqualTo(0L);
          assertThat(pool.availableLanes()).isEqualTo(256);

          // 2 MiB read at non-zero offset (WL2-style, FRAME_SHM_DATA_EOF single partial slot)
          int twoMib = 2 * MIB;
          long off2 = 6L * MIB;
          byte[] slice2 =
              session
                  .readAs(
                      ReadProjectionConfigs.asFutureBytes()
                          .withRangeSpec(RangeSpec.of(off2, twoMib)))
                  .get(10, TimeUnit.SECONDS);
          assertThat(slice2.length).isEqualTo(twoMib);
          assertPatternMatches(slice2, (int) off2);
          assertThat(uds.getDataPlaneClient().shmReadCount()).isEqualTo(2L);
          assertThat(pool.availableLanes()).isEqualTo(256);

          // 8 KiB read (WL4-style): MUST bypass SHM and stay on Tier 1 gRPC
          int eightK = 8 * 1024;
          long off8k = 123_456L;
          byte[] slice8k =
              session
                  .readAs(
                      ReadProjectionConfigs.asFutureBytes()
                          .withRangeSpec(RangeSpec.of(off8k, eightK)))
                  .get(10, TimeUnit.SECONDS);
          assertThat(slice8k.length).isEqualTo(eightK);
          assertPatternMatches(slice8k, (int) off8k);
          assertThat(uds.getDataPlaneClient().shmReadCount()).isEqualTo(2L);
          assertThat(uds.getDataPlaneClient().rawReadCount()).isEqualTo(0L);

          // Verify PSS + dataPlane telemetry on live sidecar
          WorkloadResult.ProcessSnapshot snap =
              WorkloadResult.ProcessSnapshot.capture(Optional.of(uds), false);
          assertThat(snap.dataPlane).isEqualTo("shm");
          assertThat(snap.shmLaneFallbacks).isEqualTo(0L);
          if (Files.isReadable(Paths.get("/proc/self/smaps_rollup"))) {
            assertThat(snap.jvmPssBytes).isGreaterThan(0L);
            assertThat(snap.rustPssBytes).isGreaterThan(0L);
          }
        }
      }
      assertThat(Files.exists(Paths.get(sockShm))).isFalse();
      assertThat(Files.exists(Paths.get(sockShm + ".shm"))).isFalse();
      assertThat(Files.exists(Paths.get(sockShm + ".data"))).isFalse();

      // 2. Tier 2 raw mode (-Duds.dataplane=uds) on 16 MiB gRPC read
      String sockRaw = UdsServerRuntime.newUniqueSocketPath();
      try (UdsStorage udsRaw =
          UdsStorage.newBuilder(syntheticOptions(UdsTransport.GRPC))
              .setDriverMode(DriverMode.SIDECAR)
              .setTransport(UdsTransport.GRPC)
              .setServerRuntime(new SidecarServerRuntime(sidecarBin, sockRaw, 4, endpoint))
              .setDataPlaneMode(UdsDataPlaneClient.Mode.UDS)
              .build()) {
        assertThat(udsRaw.getActiveDataPlane()).isEqualTo("uds");
        assertThat(udsRaw.getDataPlaneClient().shmPool()).isNull();
        try (BlobReadSession session =
            udsRaw
                .blobReadSession(BlobId.of("zonal-bkt", "bench-16mib.bin"))
                .get(10, TimeUnit.SECONDS)) {
          byte[] raw16 =
              session
                  .readAs(
                      ReadProjectionConfigs.asFutureBytes()
                          .withRangeSpec(RangeSpec.of(0L, objectSize)))
                  .get(15, TimeUnit.SECONDS);
          assertThat(raw16.length).isEqualTo(objectSize);
          assertPatternMatches(raw16, 0);
          assertThat(udsRaw.getDataPlaneClient().rawReadCount()).isEqualTo(1L);
          assertThat(udsRaw.getDataPlaneClient().shmReadCount()).isEqualTo(0L);
        }
      }
      assertThat(Files.exists(Paths.get(sockRaw + ".data"))).isFalse();

      // 3. Lane exhaustion fallback: 2 lanes x 2 slots x 256 KiB with 8 concurrent 2 MiB reads
      //    verifies overflow cleanly degrades to Tier 2 RAW with 0 leaked lanes.
      perChunkDelayMs.set(5);
      String sockOverflow = UdsServerRuntime.newUniqueSocketPath();
      try (UdsStorage udsOv =
          UdsStorage.newBuilder(syntheticOptions(UdsTransport.GRPC))
              .setDriverMode(DriverMode.SIDECAR)
              .setTransport(UdsTransport.GRPC)
              .setServerRuntime(new SidecarServerRuntime(sidecarBin, sockOverflow, 4, endpoint))
              .setDataPlaneMode(UdsDataPlaneClient.Mode.SHM)
              .setShmPoolConfig(2, 2, 256 * 1024)
              .build()) {
        try (BlobReadSession session =
            udsOv
                .blobReadSession(BlobId.of("zonal-bkt", "bench-16mib.bin"))
                .get(10, TimeUnit.SECONDS)) {
          int concurrent = 8;
          int readLen = 2 * MIB;
          List<ApiFuture<byte[]>> futures = new ArrayList<ApiFuture<byte[]>>(concurrent);
          for (int i = 0; i < concurrent; i++) {
            long off = (long) i * MIB;
            futures.add(
                session.readAs(
                    ReadProjectionConfigs.asFutureBytes()
                        .withRangeSpec(RangeSpec.of(off, readLen))));
          }
          List<byte[]> results = ApiFutures.allAsList(futures).get(30, TimeUnit.SECONDS);
          assertThat(results.size()).isEqualTo(concurrent);
          for (int i = 0; i < concurrent; i++) {
            assertThat(results.get(i).length).isEqualTo(readLen);
            assertPatternMatches(results.get(i), i * MIB);
          }
          assertThat(udsOv.getShmLaneFallbacks()).isGreaterThan(0L);
          assertThat(udsOv.getDataPlaneClient().shmReadCount()).isGreaterThan(0L);
          assertThat(udsOv.getDataPlaneClient().rawReadCount()).isGreaterThan(0L);
          assertThat(udsOv.getDataPlaneClient().shmPool().availableLanes()).isEqualTo(2);
        }
      }
      assertThat(Files.exists(Paths.get(sockOverflow + ".data"))).isFalse();
    } finally {
      mockGcs.close();
    }
  }

  @Test
  public void sidecarJsonShm16Mib2MibEarlyCancelErrorMappingAndRawFallback() throws Exception {
    String sidecarBin = System.getProperty("uds.sidecar.bin", "");
    Assume.assumeFalse(
        "Pass -Duds.sidecar.bin=.../gcs-core-server to run live SHM JSON test",
        sidecarBin.isEmpty());
    Assume.assumeTrue("gcs-core-server must exist", Files.isRegularFile(Paths.get(sidecarBin)));

    final byte[] fixture = buildPatternBytes(16 * MIB);
    HttpServer httpSrv = startMockJsonGcsServer(fixture);
    try {
      String endpoint = "http://127.0.0.1:" + httpSrv.getAddress().getPort();
      String sock = UdsServerRuntime.newUniqueSocketPath();

      // 1. Tier 3 SHM JSON reads (16 MiB direct ByteBuffer, 2 MiB ranged heap ByteBuffer,
      //    early CTRL_CANCEL -> FRAME_CANCEL_ACK, and 404 FRAME_ERR).
      try (UdsStorage uds =
          UdsStorage.newBuilder(syntheticOptions(UdsTransport.JSON))
              .setDriverMode(DriverMode.SIDECAR)
              .setTransport(UdsTransport.JSON)
              .setServerRuntime(new SidecarServerRuntime(sidecarBin, sock, 4, endpoint))
              .setDataPlaneMode(UdsDataPlaneClient.Mode.SHM)
              .setShmPoolConfig(4, 2, 4 * MIB)
              .build()) {
        assertThat(uds.getActiveDataPlane()).isEqualTo("shm");
        UdsShmPool pool = uds.getDataPlaneClient().shmPool();
        assertThat(pool.availableLanes()).isEqualTo(4);

        // 16 MiB full read (4 x 4 MiB ping-pong rounds) into direct ByteBuffer
        byte[] out16 = readAllViaChannel(uds, "reg-bkt", "obj-16m.bin", 0L, -1L, true);
        assertThat(out16.length).isEqualTo(fixture.length);
        assertPatternMatches(out16, 0);
        assertThat(uds.getDataPlaneClient().shmReadCount()).isEqualTo(1L);
        assertThat(pool.availableLanes()).isEqualTo(4);

        // 2 MiB ranged read (seek + limit) into heap ByteBuffer
        int twoMib = 2 * MIB;
        long off = 5L * MIB;
        byte[] out2 = readAllViaChannel(uds, "reg-bkt", "obj-16m.bin", off, off + twoMib, false);
        assertThat(out2.length).isEqualTo(twoMib);
        assertPatternMatches(out2, (int) off);
        assertThat(uds.getDataPlaneClient().shmReadCount()).isEqualTo(2L);
        assertThat(pool.availableLanes()).isEqualTo(4);

        // Early cancel mid-stream: read only 4 KiB then close -> triggers CTRL_CANCEL &
        // FRAME_CANCEL_ACK without leaking lane or connection.
        try (ReadChannel r = uds.reader(BlobId.of("reg-bkt", "obj-16m.bin"))) {
          ByteBuffer small = ByteBuffer.allocate(4096);
          int n = r.read(small);
          assertThat(n).isEqualTo(4096);
          small.flip();
          byte[] head = new byte[4096];
          small.get(head);
          assertPatternMatches(head, 0);
        }
        assertThat(pool.availableLanes()).isEqualTo(4);
        assertThat(uds.getDataPlaneClient().pooledConnectionCount()).isAtLeast(1);

        // Follow-up read immediately reuses pooled connection & lane cleanly after cancel.
        byte[] afterCancel = readAllViaChannel(uds, "reg-bkt", "obj-16m.bin", 0L, twoMib, false);
        assertThat(afterCancel.length).isEqualTo(twoMib);
        assertPatternMatches(afterCancel, 0);
        assertThat(pool.availableLanes()).isEqualTo(4);

        // 404 Not Found error via FRAME_ERR maps to StorageException(404) with 0 leaked lanes.
        IOException err =
            assertThrows(
                IOException.class,
                () -> {
                  try (ReadChannel r = uds.reader(BlobId.of("reg-bkt", "missing.bin"))) {
                    r.read(ByteBuffer.allocate(64 * 1024));
                  }
                });
        assertThat(err.getCause()).isInstanceOf(StorageException.class);
        assertThat(((StorageException) err.getCause()).getCode()).isEqualTo(404);
        assertThat(pool.availableLanes()).isEqualTo(4);
      }
      assertThat(Files.exists(Paths.get(sock + ".data"))).isFalse();

      // 2. Tier 2 RAW JSON read (OP_READ_OBJECT_RAW) into both direct & heap ByteBuffers.
      String sockRaw = UdsServerRuntime.newUniqueSocketPath();
      try (UdsStorage udsRaw =
          UdsStorage.newBuilder(syntheticOptions(UdsTransport.JSON))
              .setDriverMode(DriverMode.SIDECAR)
              .setTransport(UdsTransport.JSON)
              .setServerRuntime(new SidecarServerRuntime(sidecarBin, sockRaw, 4, endpoint))
              .setDataPlaneMode(UdsDataPlaneClient.Mode.UDS)
              .build()) {
        assertThat(udsRaw.getActiveDataPlane()).isEqualTo("uds");
        byte[] rawDirect = readAllViaChannel(udsRaw, "reg-bkt", "obj-16m.bin", 0L, 4 * MIB, true);
        assertThat(rawDirect.length).isEqualTo(4 * MIB);
        assertPatternMatches(rawDirect, 0);
        assertThat(udsRaw.getDataPlaneClient().rawReadCount()).isEqualTo(1L);
        assertThat(udsRaw.getDataPlaneClient().shmReadCount()).isEqualTo(0L);
      }
      assertThat(Files.exists(Paths.get(sockRaw + ".data"))).isFalse();
    } finally {
      httpSrv.stop(0);
    }
  }

  @Test
  public void inprocShmPool2GibAllocationAndCleanTeardownAcrossTwoCycles() throws Exception {
    String libPath = System.getProperty("uds.inproc.lib", "");
    Assume.assumeFalse(
        "Pass -Duds.inproc.lib=.../libstorage_grpc_uds.so to run live inproc SHM test",
        libPath.isEmpty());
    Assume.assumeTrue("libstorage_grpc_uds.so must exist", Files.isRegularFile(Paths.get(libPath)));

    for (int cycle = 0; cycle < 2; cycle++) {
      String sockPath;
      try (UdsStorage uds =
          UdsStorage.newBuilder(syntheticOptions(UdsTransport.GRPC))
              .setDriverMode(DriverMode.INPROC)
              .setTransport(UdsTransport.GRPC)
              .setInprocLibraryPath(libPath)
              .setDataPlaneMode(UdsDataPlaneClient.Mode.SHM)
              .build()) {
        sockPath = uds.getSocketPath();
        assertThat(Files.exists(Paths.get(sockPath + ".data"))).isTrue();
        assertThat(uds.getActiveDataPlane()).isEqualTo("shm");

        UdsShmPool pool = uds.getDataPlaneClient().shmPool();
        assertThat(pool).isNotNull();
        assertThat(pool.poolId()).isAtLeast(1L);
        assertThat(pool.totalSize()).isEqualTo(256L * 2L * 4L * MIB);
        assertThat(pool.availableLanes()).isEqualTo(256);

        // Verify lane acquire/release lifecycle on the real 2 GiB inproc mapping
        int lane = pool.tryAcquireLane();
        assertThat(lane).isAtLeast(0);
        assertThat(pool.availableLanes()).isEqualTo(255);
        pool.releaseLane(lane);
        // Second release must be idempotent
        pool.releaseLane(lane);
        assertThat(pool.availableLanes()).isEqualTo(256);

        WorkloadResult.ProcessSnapshot snap =
            WorkloadResult.ProcessSnapshot.capture(Optional.of(uds), false);
        assertThat(snap.dataPlane).isEqualTo("shm");
        assertThat(snap.rustPssBytes).isEqualTo(0L);
        if (Files.isReadable(Paths.get("/proc/self/smaps_rollup"))) {
          assertThat(snap.jvmPssBytes).isGreaterThan(0L);
        }
      }
      assertThat(Files.exists(Paths.get(sockPath))).isFalse();
      assertThat(Files.exists(Paths.get(sockPath + ".shm"))).isFalse();
      assertThat(Files.exists(Paths.get(sockPath + ".data"))).isFalse();
    }
  }

  private static byte[] readAllViaChannel(
      UdsStorage uds, String bucket, String object, long offset, long limit, boolean directBuf)
      throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (ReadChannel r = uds.reader(BlobId.of(bucket, object))) {
      if (offset > 0L) {
        r.seek(offset);
      }
      if (limit >= 0L) {
        r.limit(limit);
      }
      ByteBuffer buf =
          directBuf ? ByteBuffer.allocateDirect(512 * 1024) : ByteBuffer.allocate(512 * 1024);
      byte[] scratch = new byte[512 * 1024];
      int n;
      while ((n = r.read(buf)) != -1) {
        buf.flip();
        buf.get(scratch, 0, n);
        out.write(scratch, 0, n);
        buf.clear();
      }
    }
    return out.toByteArray();
  }

  private static byte[] buildPatternBytes(int len) {
    byte[] data = new byte[len];
    for (int i = 0; i < len; i++) {
      data[i] = (byte) ((i * 31 + 17) & 0xFF);
    }
    return data;
  }

  private static void assertPatternMatches(byte[] actual, int startOffset) {
    for (int i = 0; i < actual.length; i++) {
      byte expected = (byte) (((startOffset + i) * 31 + 17) & 0xFF);
      if (actual[i] != expected) {
        throw new AssertionError(
            "Byte mismatch at index "
                + i
                + " (abs offset "
                + (startOffset + i)
                + "): expected "
                + (expected & 0xFF)
                + ", got "
                + (actual[i] & 0xFF));
      }
    }
  }

  private static StorageOptions syntheticOptions(UdsTransport transport) {
    OAuth2Credentials creds =
        new OAuth2Credentials() {
          @Override
          public AccessToken refreshAccessToken() {
            return new AccessToken(
                "shm-test-token", new Date(System.currentTimeMillis() + 3600_000L));
          }
        };
    if (transport == UdsTransport.GRPC) {
      return StorageOptions.grpc()
          .setProjectId("vaibhavpratap-sdk-test")
          .setCredentials(creds)
          .setAttemptDirectPath(false)
          .build();
    }
    return StorageOptions.http()
        .setProjectId("vaibhavpratap-sdk-test")
        .setCredentials(creds)
        .build();
  }

  /** Local plaintext GCS JSON media mock server for live Rust sidecar SHM tests. */
  private static HttpServer startMockJsonGcsServer(final byte[] fixture) throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 32);
    server.setExecutor(Executors.newCachedThreadPool());
    server.createContext(
        "/storage/v1/b/",
        new HttpHandler() {
          @Override
          public void handle(HttpExchange exchange) throws IOException {
            String path = exchange.getRequestURI().getPath();
            if (path.endsWith("/o/missing.bin")) {
              byte[] errBody =
                  "{\"error\":{\"code\":404,\"message\":\"No such object: reg-bkt/missing.bin\"}}"
                      .getBytes(StandardCharsets.UTF_8);
              exchange.getResponseHeaders().add("Content-Type", "application/json");
              exchange.sendResponseHeaders(404, errBody.length);
              try (OutputStream os = exchange.getResponseBody()) {
                os.write(errBody);
              }
              return;
            }

            int start = 0;
            int end = fixture.length - 1;
            int status = 200;
            String rangeHdr = exchange.getRequestHeaders().getFirst("Range");
            if (rangeHdr != null && rangeHdr.startsWith("bytes=")) {
              String spec = rangeHdr.substring("bytes=".length());
              int dash = spec.indexOf('-');
              start = Integer.parseInt(spec.substring(0, dash));
              if (dash + 1 < spec.length()) {
                end = Math.min(fixture.length - 1, Integer.parseInt(spec.substring(dash + 1)));
              }
              status = 206;
              exchange
                  .getResponseHeaders()
                  .add("Content-Range", "bytes " + start + "-" + end + "/" + fixture.length);
            }
            int len = end - start + 1;
            exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
            exchange.getResponseHeaders().add("x-goog-generation", "1001");
            exchange.getResponseHeaders().add("x-goog-metageneration", "1");
            exchange
                .getResponseHeaders()
                .add("x-goog-stored-content-length", Integer.toString(fixture.length));
            exchange.sendResponseHeaders(status, len);
            try (OutputStream os = exchange.getResponseBody()) {
              int pos = start;
              int remaining = len;
              while (remaining > 0) {
                int chunk = Math.min(remaining, 256 * 1024);
                os.write(fixture, pos, chunk);
                pos += chunk;
                remaining -= chunk;
              }
            } catch (IOException ignored) {
              // Client cancelled stream early (e.g. CTRL_CANCEL test).
            }
          }
        });
    server.start();
    return server;
  }

  /** Local plaintext GCS v2 {@code BidiReadObject} gRPC mock server for live Rust sidecar tests. */
  private static final class MockBidiReadGrpcServer implements AutoCloseable {
    private final byte[] fixture;
    private final AtomicInteger perChunkDelayMs;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private Server server;

    MockBidiReadGrpcServer(byte[] fixture, AtomicInteger perChunkDelayMs) {
      this.fixture = fixture;
      this.perChunkDelayMs = perChunkDelayMs;
    }

    void start() throws IOException {
      server =
          NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
              .maxInboundMessageSize(64 * MIB)
              .addService(
                  new StorageGrpc.StorageImplBase() {
                    @Override
                    public StreamObserver<BidiReadObjectRequest> bidiReadObject(
                        final StreamObserver<BidiReadObjectResponse> resp) {
                      final Object sendLock = new Object();
                      return new StreamObserver<BidiReadObjectRequest>() {
                        @Override
                        public void onNext(final BidiReadObjectRequest req) {
                          if (req.hasReadObjectSpec()) {
                            synchronized (sendLock) {
                              resp.onNext(
                                  BidiReadObjectResponse.newBuilder()
                                      .setMetadata(
                                          com.google.storage.v2.Object.newBuilder()
                                              .setBucket(req.getReadObjectSpec().getBucket())
                                              .setName(req.getReadObjectSpec().getObject())
                                              .setGeneration(9001L)
                                              .setSize(fixture.length)
                                              .build())
                                      .build());
                            }
                          }
                          for (final ReadRange r : req.getReadRangesList()) {
                            executor.execute(
                                new Runnable() {
                                  @Override
                                  public void run() {
                                    streamRange(r, resp, sendLock);
                                  }
                                });
                          }
                        }

                        @Override
                        public void onError(Throwable t) {
                          // Stream cancelled by sidecar.
                        }

                        @Override
                        public void onCompleted() {
                          synchronized (sendLock) {
                            resp.onCompleted();
                          }
                        }
                      };
                    }
                  })
              .build()
              .start();
    }

    private void streamRange(
        ReadRange r, StreamObserver<BidiReadObjectResponse> resp, Object sendLock) {
      int start = (int) Math.max(0L, r.getReadOffset());
      int end =
          r.getReadLength() > 0L
              ? (int) Math.min(fixture.length, r.getReadOffset() + r.getReadLength())
              : fixture.length;
      int piece = 256 * 1024;
      int pos = start;
      while (pos < end) {
        int next = Math.min(end, pos + piece);
        boolean isLast = (next == end);
        int delay = perChunkDelayMs.get();
        if (delay > 0) {
          try {
            Thread.sleep(delay);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
          }
        }
        BidiReadObjectResponse msg =
            BidiReadObjectResponse.newBuilder()
                .addObjectDataRanges(
                    ObjectRangeData.newBuilder()
                        .setChecksummedData(
                            ChecksummedData.newBuilder()
                                .setContent(ByteString.copyFrom(fixture, pos, next - pos))
                                .build())
                        .setReadRange(
                            ReadRange.newBuilder()
                                .setReadId(r.getReadId())
                                .setReadOffset(pos)
                                .setReadLength(next - pos)
                                .build())
                        .setRangeEnd(isLast)
                        .build())
                .build();
        synchronized (sendLock) {
          try {
            resp.onNext(msg);
          } catch (RuntimeException ignored) {
            return;
          }
        }
        pos = next;
      }
    }

    int port() {
      return server.getPort();
    }

    @Override
    public void close() {
      if (server != null) {
        server.shutdownNow();
        try {
          server.awaitTermination(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      executor.shutdownNow();
    }
  }

  /** Minimal hermetic UDS server capturing raw {@code WriteObject} bytes for zero-copy testing. */
  private static final class CapturingWriteRuntime
      extends GcsCoreGrpc.GcsCoreImplBase implements UdsServerRuntime {
    private final String socketPath = UdsServerRuntime.newUniqueSocketPath();
    private EpollEventLoopGroup bossGroup;
    private EpollEventLoopGroup workerGroup;
    private Server server;
    private volatile byte[] lastPayload = new byte[0];

    byte[] lastPayload() {
      return lastPayload;
    }

    @Override
    public void start() throws IOException {
      UdsServerRuntime.unlinkSocketFiles(socketPath);
      bossGroup = new EpollEventLoopGroup(1, new DefaultThreadFactory("zc-write-boss", true));
      workerGroup = new EpollEventLoopGroup(2, new DefaultThreadFactory("zc-write-worker", true));
      server =
          NettyServerBuilder.forAddress(new DomainSocketAddress(socketPath))
              .bossEventLoopGroup(bossGroup)
              .workerEventLoopGroup(workerGroup)
              .channelType(EpollServerDomainSocketChannel.class)
              .maxInboundMessageSize(64 * MIB)
              .addService(this)
              .build()
              .start();
    }

    @Override
    public String socketPath() {
      return socketPath;
    }

    @Override
    public boolean isAlive() {
      return server != null && !server.isShutdown();
    }

    @Override
    public OptionalLong serverPid() {
      return OptionalLong.empty();
    }

    @Override
    public void close() {
      if (server != null) {
        server.shutdownNow();
      }
      if (bossGroup != null) {
        bossGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS);
      }
      if (workerGroup != null) {
        workerGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS);
      }
      UdsServerRuntime.unlinkSocketFiles(socketPath);
    }

    @Override
    public void ping(PingRequest req, StreamObserver<PingResponse> resp) {
      resp.onNext(PingResponse.newBuilder().setPayload(req.getPayload()).build());
      resp.onCompleted();
    }

    @Override
    public void createSession(
        CreateSessionRequest req, StreamObserver<CreateSessionResponse> resp) {
      resp.onNext(CreateSessionResponse.newBuilder().setSessionId("zc-sess").build());
      resp.onCompleted();
    }

    @Override
    public void closeSession(SessionRef req, StreamObserver<Empty> resp) {
      resp.onNext(Empty.getDefaultInstance());
      resp.onCompleted();
    }

    @Override
    public void stats(StatsRequest req, StreamObserver<StatsResponse> resp) {
      resp.onNext(StatsResponse.newBuilder().setPid(1).build());
      resp.onCompleted();
    }

    @Override
    public void shutdown(Empty req, StreamObserver<Empty> resp) {
      resp.onNext(Empty.getDefaultInstance());
      resp.onCompleted();
    }

    @Override
    public StreamObserver<WriteRequest> writeObject(
        final StreamObserver<WriteObjectResponse> resp) {
      final ByteArrayOutputStream acc = new ByteArrayOutputStream();
      return new StreamObserver<WriteRequest>() {
        @Override
        public void onNext(WriteRequest req) {
          if (req.hasData()) {
            try {
              req.getData().writeTo(acc);
            } catch (IOException e) {
              resp.onError(Status.INTERNAL.withCause(e).asRuntimeException());
            }
          }
        }

        @Override
        public void onError(Throwable t) {
          // Client cancelled.
        }

        @Override
        public void onCompleted() {
          byte[] bytes = acc.toByteArray();
          lastPayload = bytes;
          resp.onNext(
              WriteObjectResponse.newBuilder()
                  .setSize(bytes.length)
                  .setGeneration(1L)
                  .build());
          resp.onCompleted();
        }
      };
    }
  }
}
