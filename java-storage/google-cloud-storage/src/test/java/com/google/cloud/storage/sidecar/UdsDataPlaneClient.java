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

import com.google.api.core.ApiFuture;
import com.google.api.core.SettableApiFuture;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.UdsPackageBridge;
import com.google.cloud.storage.sidecar.proto.ObjectMeta;
import com.google.common.util.concurrent.MoreExecutors;
import com.sun.jna.Memory;
import com.sun.jna.Native;
import com.sun.jna.Pointer;
import io.grpc.Status;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Locale;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * High-throughput binary data-plane client over {@code <socket>.data} matching Rust {@code
 * storage_grpc_uds::dataplane}.
 *
 * <p>Supports three automatic tiers configured via {@code -Duds.dataplane=auto|shm|uds|grpc}:
 *
 * <ul>
 *   <li><b>Tier 3 ({@code shm}):</b> Pre-mapped multi-lane Linux {@code memfd} pool ({@link
 *       UdsShmPool}) with 8-byte slot notifications and 1-byte ACKs.
 *   <li><b>Tier 2 ({@code uds}):</b> Coalesced raw binary streaming over pooled {@code AF_UNIX}
 *       connections when SHM is disabled or all lanes are busy.
 *   <li><b>Tier 1 ({@code grpc}):</b> Disabled data plane (caller uses gRPC {@code ReadRange} /
 *       {@code ReadObject} directly).
 * </ul>
 */
public final class UdsDataPlaneClient implements AutoCloseable {

  /** Data-plane mode selection matching {@code -Duds.dataplane}. */
  public enum Mode {
    AUTO,
    SHM,
    UDS,
    GRPC;

    public static Mode fromSystemProperty() {
      String raw = System.getProperty("uds.dataplane", "auto").trim().toLowerCase(Locale.US);
      if ("auto".equals(raw) || raw.isEmpty()) {
        return AUTO;
      }
      if ("shm".equals(raw)) {
        return SHM;
      }
      if ("uds".equals(raw)) {
        return UDS;
      }
      if ("grpc".equals(raw)) {
        return GRPC;
      }
      throw new IllegalArgumentException(
          "Invalid -Duds.dataplane value '" + raw + "'; expected auto|shm|uds|grpc");
    }
  }

  public static final int DEFAULT_SHM_MIN_BYTES = Integer.getInteger("uds.shm.min.bytes", 65_536);
  public static final int DEFAULT_MAX_CONNS = Integer.getInteger("uds.dataplane.max.conns", 256);
  public static final int DEFAULT_SOCKBUF_BYTES =
      Integer.getInteger("uds.dataplane.sockbuf.bytes", 4 * 1024 * 1024);

  // Client -> Server opcodes & control tokens (must match Rust dataplane.rs).
  private static final byte CTRL_ACK = 0x01;
  private static final byte CTRL_CANCEL = (byte) 0xFF;
  private static final byte OP_READ_RANGE_RAW = 0x21;
  private static final byte OP_READ_OBJECT_RAW = 0x22;
  private static final byte OP_READ_RANGE_SHM = 0x23;
  private static final byte OP_READ_OBJECT_SHM = 0x24;

  // Server -> Client 8-byte frame types (must match Rust dataplane.rs).
  private static final int FRAME_RAW_DATA = 1;
  private static final int FRAME_RAW_DATA_EOF = 2;
  private static final int FRAME_EOF = 3;
  private static final int FRAME_META = 4;
  private static final int FRAME_ERR = 5;
  private static final int FRAME_SHM_DATA = 6;
  private static final int FRAME_SHM_DATA_EOF = 7;
  private static final int FRAME_CANCEL_ACK = 8;

  private static final int FRAME_HEADER_BYTES = 8;
  private static final int RAW_SCRATCH_BYTES = 256 * 1024;

  private final String dataSocketPath;
  private final boolean active;
  private final String activeModeName;
  private final int minBytes;
  private final int maxConns;
  private final int sockBufBytes;
  private final UdsShmPool shmPool;
  private final ConcurrentLinkedDeque<UnixDataConn> connPool =
      new ConcurrentLinkedDeque<UnixDataConn>();
  private final AtomicInteger pooledConnCount = new AtomicInteger(0);
  private final ThreadPoolExecutor asyncExecutor;
  private final AtomicLong shmReads = new AtomicLong(0L);
  private final AtomicLong rawReads = new AtomicLong(0L);
  private final AtomicLong laneFallbacks = new AtomicLong(0L);
  private final AtomicBoolean closed = new AtomicBoolean(false);

  private UdsDataPlaneClient(
      String dataSocketPath,
      boolean active,
      String activeModeName,
      int minBytes,
      int maxConns,
      int sockBufBytes,
      UdsShmPool shmPool) {
    this.dataSocketPath = dataSocketPath;
    this.active = active;
    this.activeModeName = activeModeName;
    this.minBytes = minBytes;
    this.maxConns = maxConns;
    this.sockBufBytes = sockBufBytes;
    this.shmPool = shmPool;
    if (active) {
      final AtomicInteger tid = new AtomicInteger(1);
      ThreadFactory tf =
          new ThreadFactory() {
            @Override
            public Thread newThread(Runnable r) {
              Thread t = new Thread(r, "gcs-uds-dp-" + tid.getAndIncrement());
              t.setDaemon(true);
              return t;
            }
          };
      int threads = Math.max(64, maxConns);
      ThreadPoolExecutor exec =
          new ThreadPoolExecutor(
              threads, threads, 60L, TimeUnit.SECONDS, new LinkedBlockingQueue<Runnable>(), tf);
      exec.allowCoreThreadTimeOut(true);
      this.asyncExecutor = exec;
    } else {
      this.asyncExecutor = null;
    }
  }

  /** Creates a disabled Tier-1-only data-plane client (all reads remain on gRPC). */
  public static UdsDataPlaneClient disabled() {
    return new UdsDataPlaneClient("", false, "grpc", DEFAULT_SHM_MIN_BYTES, 0, 0, null);
  }

  /**
   * Initializes a data-plane client connected to {@code <socketPath>.data} according to {@code
   * mode}.
   */
  public static UdsDataPlaneClient create(
      String socketPath,
      Mode mode,
      int minBytes,
      int numLanes,
      int slotsPerLane,
      int slotBytes)
      throws IOException {
    if (mode == Mode.GRPC || socketPath == null || socketPath.isEmpty()) {
      return disabled();
    }
    String dpPath = socketPath + ".data";
    if (!UnixNative.isSupported()) {
      if (mode == Mode.AUTO) {
        return disabled();
      }
      throw new IOException("Native AF_UNIX data plane unavailable on this platform");
    }

    if (!dpPath.startsWith("@") && !Files.exists(Paths.get(dpPath))) {
      if (mode == Mode.AUTO) {
        return disabled();
      }
      throw new IOException("Data plane socket does not exist: " + dpPath);
    }

    // Probe .data socket reachability first so stale/mock servers degrade cleanly in AUTO mode.
    int probeFd;
    try {
      probeFd = UnixNative.connectUnix(dpPath, DEFAULT_SOCKBUF_BYTES);
    } catch (IOException e) {
      if (mode == Mode.AUTO) {
        return disabled();
      }
      throw e;
    }
    UnixNative.closeQuietly(probeFd);

    if (mode == Mode.UDS) {
      return new UdsDataPlaneClient(
          dpPath, true, "uds", minBytes, DEFAULT_MAX_CONNS, DEFAULT_SOCKBUF_BYTES, null);
    }

    UdsShmPool pool = null;
    try {
      pool = UdsShmPool.allocate(dpPath, numLanes, slotsPerLane, slotBytes);
    } catch (IOException e) {
      if (mode == Mode.SHM) {
        throw e;
      }
      // AUTO mode falls back to Tier 2 raw UDS streaming if SHM allocation fails.
      return new UdsDataPlaneClient(
          dpPath, true, "uds", minBytes, DEFAULT_MAX_CONNS, DEFAULT_SOCKBUF_BYTES, null);
    }

    return new UdsDataPlaneClient(
        dpPath, true, "shm", minBytes, DEFAULT_MAX_CONNS, DEFAULT_SOCKBUF_BYTES, pool);
  }

  public boolean isActive() {
    return active && !closed.get();
  }

  public String activeMode() {
    return activeModeName;
  }

  public int minBytes() {
    return minBytes;
  }

  public long shmReadCount() {
    return shmReads.get();
  }

  public long rawReadCount() {
    return rawReads.get();
  }

  public long laneFallbackCount() {
    return laneFallbacks.get();
  }

  public UdsShmPool shmPool() {
    return shmPool;
  }

  public int pooledConnectionCount() {
    return pooledConnCount.get();
  }

  /**
   * Executes a persistent-handle range read asynchronously over {@code <socket>.data} using SHM
   * (Tier 3) or raw coalesced streaming (Tier 2).
   */
  public ApiFuture<byte[]> readRangeFuture(
      final long handle,
      final long offset,
      final long length,
      final int initialCapacity,
      final int rawBatchBytes) {
    final SettableApiFuture<byte[]> future = SettableApiFuture.create();
    if (!isActive()) {
      future.setException(new IOException("UdsDataPlaneClient is closed"));
      return future;
    }

    final AtomicBoolean cancelled = new AtomicBoolean(false);
    final AtomicBoolean workerCompleted = new AtomicBoolean(false);
    final Object cancelLock = new Object();
    final UnixDataConn[] activeConnRef = new UnixDataConn[1];

    future.addListener(
        new Runnable() {
          @Override
          public void run() {
            if (future.isCancelled() || !workerCompleted.get()) {
              cancelled.set(true);
              synchronized (cancelLock) {
                UnixDataConn c = activeConnRef[0];
                if (c != null) {
                  c.poisoned = true;
                  UnixNative.shutdownQuietly(c.fd);
                }
              }
            }
          }
        },
        MoreExecutors.directExecutor());

    try {
      asyncExecutor.execute(
          new Runnable() {
            @Override
            public void run() {
              if (cancelled.get() || future.isDone()) {
                return;
              }
              try {
                byte[] bytes =
                    readRangeSync(
                        handle,
                        offset,
                        length,
                        initialCapacity,
                        rawBatchBytes,
                        cancelled,
                        cancelLock,
                        activeConnRef);
                workerCompleted.set(true);
                future.set(bytes);
              } catch (Throwable t) {
                workerCompleted.set(true);
                if (!future.isDone()) {
                  future.setException(
                      t instanceof StorageException ? t : UdsPackageBridge.toStorageException(t));
                }
              }
            }
          });
    } catch (RuntimeException e) {
      future.setException(new IOException("Failed to schedule data-plane range read", e));
    }
    return future;
  }

  private byte[] readRangeSync(
      long handle,
      long offset,
      long length,
      int initialCapacity,
      int rawBatchBytes,
      AtomicBoolean cancelled,
      Object cancelLock,
      UnixDataConn[] activeConnRef)
      throws IOException {
    UnixDataConn conn = acquireConn();
    int lane = -1;
    boolean healthy = false;
    try {
      synchronized (cancelLock) {
        if (cancelled.get()) {
          healthy = true;
          throw new IOException("Range read cancelled");
        }
        activeConnRef[0] = conn;
      }

      if (shmPool != null) {
        lane = shmPool.tryAcquireLane();
        if (lane < 0) {
          laneFallbacks.incrementAndGet();
        }
      }

      byte[] result;
      if (lane >= 0) {
        shmReads.incrementAndGet();
        sendReadRangeShm(conn, handle, offset, length, shmPool.poolId(), lane);
        result = readShmFramesToArray(conn, lane, initialCapacity, cancelled);
      } else {
        rawReads.incrementAndGet();
        sendReadRangeRaw(conn, handle, offset, length, rawBatchBytes);
        result = readRawFramesToArray(conn, initialCapacity);
      }
      healthy = !conn.poisoned;
      return result;
    } finally {
      synchronized (cancelLock) {
        activeConnRef[0] = null;
      }
      if (lane >= 0 && shmPool != null) {
        shmPool.releaseLane(lane);
      }
      releaseConn(conn, healthy && !conn.poisoned);
    }
  }

  private byte[] readShmFramesToArray(
      UnixDataConn conn, int lane, int initialCapacity, AtomicBoolean cancelled) throws IOException {
    byte[] buf = new byte[initialCapacity > 0 ? initialCapacity : 64 * 1024];
    int writePos = 0;
    while (true) {
      conn.readFrameHeader();
      int type = conn.hdrType();
      int aux = conn.hdrAux();
      int len = conn.hdrLen();
      if (type == FRAME_SHM_DATA) {
        if (len > 0) {
          buf = ensureCapacity(buf, writePos, len);
          shmPool.copySlotTo(lane, aux, 0, buf, writePos, len);
          writePos += len;
        }
        if (cancelled.get()) {
          cancelAndDrainShm(conn);
          throw new IOException("Range read cancelled");
        }
        conn.sendCtrlByte(CTRL_ACK);
      } else if (type == FRAME_SHM_DATA_EOF) {
        if (len > 0) {
          buf = ensureCapacity(buf, writePos, len);
          shmPool.copySlotTo(lane, aux, 0, buf, writePos, len);
          writePos += len;
        }
        break;
      } else if (type == FRAME_EOF) {
        break;
      } else if (type == FRAME_ERR) {
        throw readFrameError(conn, aux, len);
      } else {
        conn.poisoned = true;
        throw new IOException("Unexpected SHM data-plane frame type: " + type);
      }
    }
    return (writePos == buf.length) ? buf : Arrays.copyOf(buf, writePos);
  }

  private byte[] readRawFramesToArray(UnixDataConn conn, int initialCapacity) throws IOException {
    byte[] buf = new byte[initialCapacity > 0 ? initialCapacity : 64 * 1024];
    int writePos = 0;
    while (true) {
      conn.readFrameHeader();
      int type = conn.hdrType();
      int aux = conn.hdrAux();
      int len = conn.hdrLen();
      if (type == FRAME_RAW_DATA || type == FRAME_RAW_DATA_EOF) {
        if (len > 0) {
          buf = ensureCapacity(buf, writePos, len);
          conn.recvIntoArray(buf, writePos, len);
          writePos += len;
        }
        if (type == FRAME_RAW_DATA_EOF) {
          break;
        }
      } else if (type == FRAME_EOF) {
        break;
      } else if (type == FRAME_ERR) {
        throw readFrameError(conn, aux, len);
      } else {
        conn.poisoned = true;
        throw new IOException("Unexpected RAW data-plane frame type: " + type);
      }
    }
    return (writePos == buf.length) ? buf : Arrays.copyOf(buf, writePos);
  }

  /**
   * Opens a streaming object read over {@code <socket>.data} for {@link
   * UdsStorage.UdsReadChannel}, copying directly from SHM slots into caller {@link ByteBuffer}s.
   */
  public ObjectReadStream openObjectStream(
      String bucket,
      String object,
      String sessionId,
      long offset,
      long length,
      long generation,
      OptionalLong ifGenMatch,
      int transportProtoVal,
      int rawBatchBytes)
      throws IOException {
    if (!isActive()) {
      throw new IOException("UdsDataPlaneClient is closed");
    }
    UnixDataConn conn = acquireConn();
    int lane = -1;
    boolean transferredOwnership = false;
    boolean connReusable = false;
    try {
      if (shmPool != null) {
        lane = shmPool.tryAcquireLane();
        if (lane < 0) {
          laneFallbacks.incrementAndGet();
        }
      }

      if (lane >= 0) {
        shmReads.incrementAndGet();
        sendReadObject(
            conn,
            OP_READ_OBJECT_SHM,
            offset,
            length,
            generation,
            ifGenMatch,
            transportProtoVal,
            rawBatchBytes,
            bucket,
            object,
            sessionId,
            true,
            shmPool.poolId(),
            lane);
      } else {
        rawReads.incrementAndGet();
        sendReadObject(
            conn,
            OP_READ_OBJECT_RAW,
            offset,
            length,
            generation,
            ifGenMatch,
            transportProtoVal,
            rawBatchBytes,
            bucket,
            object,
            sessionId,
            false,
            0L,
            0);
      }

      // First frame for OP_READ_OBJECT_* is FRAME_META (or FRAME_ERR on open error).
      conn.readFrameHeader();
      int type = conn.hdrType();
      int aux = conn.hdrAux();
      int len = conn.hdrLen();
      if (type == FRAME_ERR) {
        StorageException err = readFrameError(conn, aux, len);
        connReusable = !conn.poisoned;
        throw err;
      }
      if (type != FRAME_META) {
        conn.poisoned = true;
        throw new IOException("Expected FRAME_META (4) on ReadObject, got frame type " + type);
      }
      ObjectMeta meta;
      if (len > 0) {
        byte[] metaBytes = new byte[len];
        conn.recvIntoArray(metaBytes, 0, len);
        meta = ObjectMeta.parseFrom(metaBytes);
      } else {
        meta = ObjectMeta.getDefaultInstance();
      }

      ObjectReadStream stream = new ObjectReadStream(conn, lane, meta);
      transferredOwnership = true;
      return stream;
    } finally {
      if (!transferredOwnership) {
        if (lane >= 0 && shmPool != null) {
          shmPool.releaseLane(lane);
        }
        releaseConn(conn, connReusable && !conn.poisoned);
      }
    }
  }

  /** Active streaming read over {@code <socket>.data} backed by either SHM (Tier 3) or raw UDS. */
  public final class ObjectReadStream implements AutoCloseable {
    private final ObjectMeta meta;
    private UnixDataConn conn;
    private int lane;
    private boolean finished = false;

    // SHM slot cursor state.
    private int activeSlot = -1;
    private int activeSlotPos = 0;
    private int activeSlotLen = 0;
    private boolean activeSlotIsEof = false;

    // RAW frame cursor state.
    private int rawFrameRemaining = 0;
    private boolean rawFrameIsEof = false;

    ObjectReadStream(UnixDataConn conn, int lane, ObjectMeta meta) {
      this.conn = conn;
      this.lane = lane;
      this.meta = meta;
    }

    public ObjectMeta meta() {
      return meta;
    }

    public boolean isShm() {
      return lane >= 0;
    }

    /**
     * Reads up to {@code dst.remaining()} bytes directly from the active SHM slot (or raw frame)
     * into {@code dst}, returning {@code -1} at EOF.
     */
    public int read(ByteBuffer dst) throws IOException {
      if (finished) {
        return -1;
      }
      if (!dst.hasRemaining()) {
        return 0;
      }
      return (lane >= 0) ? readShm(dst) : readRaw(dst);
    }

    private int readShm(ByteBuffer dst) throws IOException {
      int totalCopied = 0;
      try {
        while (dst.hasRemaining()) {
          if (activeSlot < 0) {
            if (totalCopied > 0) {
              return totalCopied;
            }
            conn.readFrameHeader();
            int type = conn.hdrType();
            int aux = conn.hdrAux();
            int len = conn.hdrLen();
            if (type == FRAME_SHM_DATA || type == FRAME_SHM_DATA_EOF) {
              if (len == 0) {
                if (type == FRAME_SHM_DATA_EOF) {
                  finishClean(true);
                  return -1;
                }
                conn.sendCtrlByte(CTRL_ACK);
                continue;
              }
              activeSlot = aux;
              activeSlotPos = 0;
              activeSlotLen = len;
              activeSlotIsEof = (type == FRAME_SHM_DATA_EOF);
            } else if (type == FRAME_EOF) {
              finishClean(true);
              return -1;
            } else if (type == FRAME_ERR) {
              StorageException err = readFrameError(conn, aux, len);
              finishClean(!conn.poisoned);
              throw err;
            } else {
              conn.poisoned = true;
              finishClean(false);
              throw new IOException("Unexpected SHM stream frame type: " + type);
            }
          }

          int avail = activeSlotLen - activeSlotPos;
          int toCopy = Math.min(dst.remaining(), avail);
          shmPool.copySlotTo(lane, activeSlot, activeSlotPos, dst, toCopy);
          activeSlotPos += toCopy;
          totalCopied += toCopy;

          if (activeSlotPos >= activeSlotLen) {
            boolean wasEof = activeSlotIsEof;
            activeSlot = -1;
            activeSlotPos = 0;
            activeSlotLen = 0;
            activeSlotIsEof = false;
            if (wasEof) {
              finishClean(true);
              return totalCopied;
            }
            conn.sendCtrlByte(CTRL_ACK);
          }
        }
        return totalCopied;
      } catch (IOException e) {
        finishClean(false);
        throw e;
      }
    }

    private int readRaw(ByteBuffer dst) throws IOException {
      int totalCopied = 0;
      try {
        while (dst.hasRemaining()) {
          if (rawFrameRemaining == 0) {
            if (rawFrameIsEof) {
              finishClean(true);
              return totalCopied > 0 ? totalCopied : -1;
            }
            if (totalCopied > 0) {
              return totalCopied;
            }
            conn.readFrameHeader();
            int type = conn.hdrType();
            int aux = conn.hdrAux();
            int len = conn.hdrLen();
            if (type == FRAME_RAW_DATA || type == FRAME_RAW_DATA_EOF) {
              rawFrameRemaining = len;
              rawFrameIsEof = (type == FRAME_RAW_DATA_EOF);
              if (len == 0 && rawFrameIsEof) {
                finishClean(true);
                return -1;
              }
              continue;
            } else if (type == FRAME_EOF) {
              finishClean(true);
              return -1;
            } else if (type == FRAME_ERR) {
              StorageException err = readFrameError(conn, aux, len);
              finishClean(!conn.poisoned);
              throw err;
            } else {
              conn.poisoned = true;
              finishClean(false);
              throw new IOException("Unexpected RAW stream frame type: " + type);
            }
          }

          int toRead = Math.min(dst.remaining(), rawFrameRemaining);
          conn.recvIntoByteBuffer(dst, toRead);
          rawFrameRemaining -= toRead;
          totalCopied += toRead;
          if (rawFrameRemaining == 0 && rawFrameIsEof) {
            finishClean(true);
            return totalCopied;
          }
        }
        return totalCopied;
      } catch (IOException e) {
        finishClean(false);
        throw e;
      }
    }

    private void finishClean(boolean reusableConn) {
      if (finished) {
        return;
      }
      finished = true;
      int releasedLane = lane;
      lane = -1;
      UnixDataConn c = conn;
      conn = null;
      if (releasedLane >= 0 && shmPool != null) {
        shmPool.releaseLane(releasedLane);
      }
      if (c != null) {
        releaseConn(c, reusableConn && !c.poisoned);
      }
    }

    @Override
    public void close() {
      if (finished) {
        return;
      }
      boolean reusable = false;
      if (conn != null && lane >= 0) {
        if (activeSlotIsEof) {
          // Server already sent FRAME_SHM_DATA_EOF and released LaneGuard; connection is idle.
          reusable = !conn.poisoned;
        } else {
          try {
            cancelAndDrainShm(conn);
            reusable = !conn.poisoned;
          } catch (IOException ignored) {
            reusable = false;
          }
        }
      }
      // For mid-stream RAW close, reusable stays false so the socket closes cleanly and Rust drops
      // the upstream GCS reader immediately.
      finishClean(reusable);
    }
  }

  private void cancelAndDrainShm(UnixDataConn conn) throws IOException {
    conn.sendCtrlByte(CTRL_CANCEL);
    while (true) {
      conn.readFrameHeader();
      int type = conn.hdrType();
      int len = conn.hdrLen();
      if (type == FRAME_CANCEL_ACK) {
        return;
      }
      if (type == FRAME_SHM_DATA || type == FRAME_SHM_DATA_EOF || type == FRAME_EOF) {
        continue;
      }
      if (type == FRAME_ERR || type == FRAME_META || type == FRAME_RAW_DATA
          || type == FRAME_RAW_DATA_EOF) {
        if (len > 0) {
          conn.discardBytes(len);
        }
        continue;
      }
      conn.poisoned = true;
      throw new IOException("Unexpected frame type while draining CTRL_CANCEL: " + type);
    }
  }

  private StorageException readFrameError(UnixDataConn conn, int grpcCodeVal, int msgLen)
      throws IOException {
    String msg = "";
    if (msgLen > 0) {
      byte[] msgBytes = new byte[msgLen];
      conn.recvIntoArray(msgBytes, 0, msgLen);
      msg = new String(msgBytes, StandardCharsets.UTF_8);
    }
    Status st = Status.fromCodeValue(grpcCodeVal).withDescription(msg);
    return UdsPackageBridge.toStorageException(st.asRuntimeException());
  }

  private void sendReadRangeShm(
      UnixDataConn conn, long handle, long offset, long length, long poolId, int laneId)
      throws IOException {
    int totalLen = 6 + 36;
    ByteBuffer bb = conn.requestBuffer(totalLen);
    bb.put(OP_READ_RANGE_SHM);
    bb.put((byte) 0);
    bb.putInt(36);
    bb.putLong(handle);
    bb.putLong(offset);
    bb.putLong(length);
    bb.putLong(poolId);
    bb.putInt(laneId);
    UnixNative.sendAll(conn.fd, conn.reqMem, totalLen);
  }

  private void sendReadRangeRaw(
      UnixDataConn conn, long handle, long offset, long length, int batchBytes)
      throws IOException {
    int totalLen = 6 + 28;
    ByteBuffer bb = conn.requestBuffer(totalLen);
    bb.put(OP_READ_RANGE_RAW);
    bb.put((byte) 0);
    bb.putInt(28);
    bb.putLong(handle);
    bb.putLong(offset);
    bb.putLong(length);
    bb.putInt(Math.max(0, batchBytes));
    UnixNative.sendAll(conn.fd, conn.reqMem, totalLen);
  }

  private void sendReadObject(
      UnixDataConn conn,
      byte op,
      long offset,
      long length,
      long generation,
      OptionalLong ifGenMatch,
      int transportProtoVal,
      int batchBytes,
      String bucket,
      String object,
      String sessionId,
      boolean withShm,
      long poolId,
      int laneId)
      throws IOException {
    byte[] bktBytes = bucket.getBytes(StandardCharsets.UTF_8);
    byte[] objBytes = object.getBytes(StandardCharsets.UTF_8);
    byte[] sidBytes =
        (sessionId != null) ? sessionId.getBytes(StandardCharsets.UTF_8) : new byte[0];
    int fixed = withShm ? 56 : 44;
    int payloadLen = fixed + bktBytes.length + objBytes.length + sidBytes.length;
    int totalLen = 6 + payloadLen;

    ByteBuffer bb = conn.requestBuffer(totalLen);
    bb.put(op);
    bb.put((byte) 0);
    bb.putInt(payloadLen);
    bb.putLong(offset);
    bb.putLong(length);
    bb.putLong(generation);
    bb.putLong(ifGenMatch.isPresent() ? ifGenMatch.getAsLong() : Long.MIN_VALUE);
    bb.put((byte) transportProtoVal);
    bb.put((byte) 0);
    bb.putShort((short) bktBytes.length);
    bb.putShort((short) objBytes.length);
    bb.putShort((short) sidBytes.length);
    bb.putInt(Math.max(0, batchBytes));
    if (withShm) {
      bb.putLong(poolId);
      bb.putInt(laneId);
    }
    bb.put(bktBytes);
    bb.put(objBytes);
    bb.put(sidBytes);
    UnixNative.sendAll(conn.fd, conn.reqMem, totalLen);
  }

  private UnixDataConn acquireConn() throws IOException {
    UnixDataConn pooled = connPool.pollFirst();
    if (pooled != null) {
      pooledConnCount.decrementAndGet();
      return pooled;
    }
    int fd = UnixNative.connectUnix(dataSocketPath, sockBufBytes);
    return new UnixDataConn(fd);
  }

  private void releaseConn(UnixDataConn conn, boolean reusable) {
    if (conn == null) {
      return;
    }
    if (reusable && !closed.get() && pooledConnCount.incrementAndGet() <= maxConns) {
      connPool.offerFirst(conn);
      return;
    }
    if (reusable && !closed.get()) {
      pooledConnCount.decrementAndGet();
    }
    conn.close();
  }

  private static byte[] ensureCapacity(byte[] buf, int writePos, int extra) {
    if (writePos + extra <= buf.length) {
      return buf;
    }
    int nextCap = Math.max(buf.length * 2, writePos + extra);
    return Arrays.copyOf(buf, nextCap);
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    if (asyncExecutor != null) {
      asyncExecutor.shutdownNow();
    }
    UnixDataConn c;
    while ((c = connPool.pollFirst()) != null) {
      pooledConnCount.decrementAndGet();
      c.close();
    }
    if (shmPool != null) {
      shmPool.close();
    }
  }

  /** Pooled blocking {@code AF_UNIX} connection with reusable native scratch buffers. */
  private static final class UnixDataConn {
    final int fd;
    final Memory hdrMem = new Memory(FRAME_HEADER_BYTES);
    final ByteBuffer hdrBuf = hdrMem.getByteBuffer(0, FRAME_HEADER_BYTES).order(ByteOrder.LITTLE_ENDIAN);
    final Memory ctrlMem = new Memory(1);
    Memory reqMem = new Memory(1024);
    Memory rawScratch;
    volatile boolean poisoned = false;

    UnixDataConn(int fd) {
      this.fd = fd;
    }

    ByteBuffer requestBuffer(int size) {
      if (reqMem.size() < size) {
        reqMem = new Memory(Math.max(size, (int) reqMem.size() * 2));
      }
      return reqMem.getByteBuffer(0, size).order(ByteOrder.LITTLE_ENDIAN);
    }

    void readFrameHeader() throws IOException {
      UnixNative.recvFully(fd, hdrMem, FRAME_HEADER_BYTES);
    }

    int hdrType() {
      return hdrBuf.get(0) & 0xFF;
    }

    int hdrAux() {
      return hdrBuf.get(1) & 0xFF;
    }

    int hdrLen() {
      return hdrBuf.getInt(4);
    }

    void sendCtrlByte(byte token) throws IOException {
      ctrlMem.setByte(0, token);
      UnixNative.sendAll(fd, ctrlMem, 1);
    }

    private Memory ensureRawScratch() {
      if (rawScratch == null) {
        rawScratch = new Memory(RAW_SCRATCH_BYTES);
      }
      return rawScratch;
    }

    void recvIntoArray(byte[] dst, int dstOffset, int len) throws IOException {
      Memory scratch = ensureRawScratch();
      int remaining = len;
      int outPos = dstOffset;
      while (remaining > 0) {
        int chunk = Math.min(remaining, RAW_SCRATCH_BYTES);
        UnixNative.recvFully(fd, scratch, chunk);
        scratch.read(0, dst, outPos, chunk);
        outPos += chunk;
        remaining -= chunk;
      }
    }

    void recvIntoByteBuffer(ByteBuffer dst, int len) throws IOException {
      if (dst.isDirect()) {
        int pos = dst.position();
        Pointer directPtr = Native.getDirectBufferPointer(dst).share(pos);
        UnixNative.recvFully(fd, directPtr, len);
        dst.position(pos + len);
        return;
      }
      if (dst.hasArray()) {
        int pos = dst.position();
        recvIntoArray(dst.array(), dst.arrayOffset() + pos, len);
        dst.position(pos + len);
        return;
      }
      Memory scratch = ensureRawScratch();
      int remaining = len;
      while (remaining > 0) {
        int chunk = Math.min(remaining, RAW_SCRATCH_BYTES);
        UnixNative.recvFully(fd, scratch, chunk);
        ByteBuffer view = scratch.getByteBuffer(0, chunk);
        dst.put(view);
        remaining -= chunk;
      }
    }

    void discardBytes(int len) throws IOException {
      Memory scratch = ensureRawScratch();
      int remaining = len;
      while (remaining > 0) {
        int chunk = Math.min(remaining, RAW_SCRATCH_BYTES);
        UnixNative.recvFully(fd, scratch, chunk);
        remaining -= chunk;
      }
    }

    void close() {
      UnixNative.closeQuietly(fd);
    }
  }
}
