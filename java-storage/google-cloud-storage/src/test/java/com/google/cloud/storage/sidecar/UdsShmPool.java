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

import com.sun.jna.Memory;
import com.sun.jna.Pointer;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Client-side pre-mapped multi-lane Linux {@code memfd} shared-memory pool allocated once per
 * {@link UdsStorage} instance via {@code OP_ALLOC_SHM_POOL (0x30)} over {@code <socket>.data}.
 *
 * <p>The single {@code MAP_SHARED} mapping (default {@code 256 lanes x 2 slots x 4 MiB = 2 GiB}) is
 * sliced up front into per-{@code (lane, slot)} read-only {@link ByteBuffer}s so {@code totalSize}
 * safely exceeds {@link Integer#MAX_VALUE} with zero hot-path allocations. A {@link
 * ReentrantReadWriteLock} ensures {@link #close()} never invokes {@code munmap} while any lane
 * reader is still copying out of shared memory.
 */
public final class UdsShmPool implements AutoCloseable {

  public static final int DEFAULT_NUM_LANES = Integer.getInteger("uds.shm.lanes", 256);
  public static final int DEFAULT_SLOTS_PER_LANE = Integer.getInteger("uds.shm.slots", 2);
  public static final int DEFAULT_SLOT_BYTES =
      Integer.getInteger("uds.shm.slot.bytes", 4 * 1024 * 1024);

  private static final byte OP_ALLOC_SHM_POOL = 0x30;
  private static final int ALLOC_PAYLOAD_BYTES = 12;
  private static final int ALLOC_REPLY_BYTES = 24;

  private final long poolId;
  private final int numLanes;
  private final int slotsPerLane;
  private final int slotBytes;
  private final long totalSize;
  private final int controlSockFd;
  private final int memfd;
  private final Pointer basePtr;
  private final ByteBuffer[][] slotBuffers;
  private final ArrayBlockingQueue<Integer> freeLanes;
  private final AtomicBoolean[] laneAcquired;
  private final ReentrantReadWriteLock mappingLock = new ReentrantReadWriteLock();
  private final AtomicBoolean closed = new AtomicBoolean(false);

  private UdsShmPool(
      long poolId,
      int numLanes,
      int slotsPerLane,
      int slotBytes,
      long totalSize,
      int controlSockFd,
      int memfd,
      Pointer basePtr) {
    this.poolId = poolId;
    this.numLanes = numLanes;
    this.slotsPerLane = slotsPerLane;
    this.slotBytes = slotBytes;
    this.totalSize = totalSize;
    this.controlSockFd = controlSockFd;
    this.memfd = memfd;
    this.basePtr = basePtr;
    this.slotBuffers = new ByteBuffer[numLanes][slotsPerLane];
    this.freeLanes = new ArrayBlockingQueue<Integer>(numLanes);
    this.laneAcquired = new AtomicBoolean[numLanes];
    for (int lane = 0; lane < numLanes; lane++) {
      this.freeLanes.add(Integer.valueOf(lane));
      this.laneAcquired[lane] = new AtomicBoolean(false);
      for (int slot = 0; slot < slotsPerLane; slot++) {
        long absOff = ((long) lane * slotsPerLane + slot) * slotBytes;
        this.slotBuffers[lane][slot] = basePtr.getByteBuffer(absOff, slotBytes).asReadOnlyBuffer();
      }
    }
  }

  /** Allocates a new multi-lane {@code memfd} pool over {@code dataSocketPath}. */
  public static UdsShmPool allocate(
      String dataSocketPath, int numLanes, int slotsPerLane, int slotBytes) throws IOException {
    if (numLanes <= 0 || slotsPerLane <= 0 || slotBytes <= 0) {
      throw new IllegalArgumentException(
          "SHM pool dimensions must be > 0, got lanes="
              + numLanes
              + " slots="
              + slotsPerLane
              + " slotBytes="
              + slotBytes);
    }
    UnixNative.ensureSupported();
    int ctrlFd = UnixNative.connectUnix(dataSocketPath, 64 * 1024);
    int receivedFd = -1;
    Pointer mapped = null;
    long mappedSize = 0L;
    boolean ok = false;
    try {
      Memory req = new Memory(6 + ALLOC_PAYLOAD_BYTES);
      ByteBuffer bb = req.getByteBuffer(0, 6 + ALLOC_PAYLOAD_BYTES).order(ByteOrder.LITTLE_ENDIAN);
      bb.put(OP_ALLOC_SHM_POOL);
      bb.put((byte) 0);
      bb.putInt(ALLOC_PAYLOAD_BYTES);
      bb.putInt(numLanes);
      bb.putInt(slotsPerLane);
      bb.putInt(slotBytes);
      UnixNative.sendAll(ctrlFd, req, 6 + ALLOC_PAYLOAD_BYTES);

      byte[] reply = new byte[ALLOC_REPLY_BYTES];
      UnixNative.RecvFdResult res = UnixNative.recvFd(ctrlFd, reply);
      receivedFd = res.fd;
      ByteBuffer rbb = ByteBuffer.wrap(reply).order(ByteOrder.LITTLE_ENDIAN);
      int status = rbb.getInt();
      long poolId = rbb.getLong();
      long totalSize = rbb.getLong();
      int serverSlotSize = rbb.getInt();

      if (status != 0 || receivedFd < 0) {
        throw new IOException(
            "OP_ALLOC_SHM_POOL rejected by server: status=" + status + " fd=" + receivedFd);
      }
      long expectedSize = (long) numLanes * slotsPerLane * slotBytes;
      if (totalSize != expectedSize || serverSlotSize != slotBytes) {
        throw new IOException(
            "SHM pool geometry mismatch: server totalSize="
                + totalSize
                + " slotSize="
                + serverSlotSize
                + ", expected totalSize="
                + expectedSize
                + " slotSize="
                + slotBytes);
      }

      mapped = UnixNative.mmapReadOnly(receivedFd, totalSize);
      mappedSize = totalSize;
      UdsShmPool pool =
          new UdsShmPool(
              poolId, numLanes, slotsPerLane, slotBytes, totalSize, ctrlFd, receivedFd, mapped);
      ok = true;
      return pool;
    } finally {
      if (!ok) {
        if (mapped != null) {
          UnixNative.unmap(mapped, mappedSize);
        }
        UnixNative.closeQuietly(receivedFd);
        UnixNative.closeQuietly(ctrlFd);
      }
    }
  }

  public long poolId() {
    return poolId;
  }

  public int numLanes() {
    return numLanes;
  }

  public int slotsPerLane() {
    return slotsPerLane;
  }

  public int slotBytes() {
    return slotBytes;
  }

  public long totalSize() {
    return totalSize;
  }

  public int availableLanes() {
    return freeLanes.size();
  }

  /**
   * Attempts a non-blocking lane checkout. Returns a lane ID in {@code [0, numLanes)} that must be
   * passed to {@link #releaseLane(int)} exactly once, or {@code -1} if closed or all lanes are in
   * use.
   */
  public int tryAcquireLane() {
    mappingLock.readLock().lock();
    if (closed.get()) {
      mappingLock.readLock().unlock();
      return -1;
    }
    Integer lane = freeLanes.poll();
    if (lane == null) {
      mappingLock.readLock().unlock();
      return -1;
    }
    int laneId = lane.intValue();
    laneAcquired[laneId].set(true);
    return laneId;
  }

  /** Idempotently releases a previously acquired lane and unlocks the mapping read lock. */
  public void releaseLane(int laneId) {
    if (laneId < 0 || laneId >= numLanes) {
      return;
    }
    if (laneAcquired[laneId].compareAndSet(true, false)) {
      freeLanes.offer(Integer.valueOf(laneId));
      mappingLock.readLock().unlock();
    }
  }

  /** Copies {@code len} bytes from {@code (laneId, slotIdx)} starting at {@code srcOffset}. */
  public void copySlotTo(
      int laneId, int slotIdx, int srcOffset, byte[] dst, int dstOffset, int len) {
    if (len == 0) {
      return;
    }
    ByteBuffer buf = slotBuffers[laneId][slotIdx];
    buf.limit(srcOffset + len);
    buf.position(srcOffset);
    buf.get(dst, dstOffset, len);
  }

  /** Copies {@code len} bytes from {@code (laneId, slotIdx)} straight into {@code dst}. */
  public void copySlotTo(int laneId, int slotIdx, int srcOffset, ByteBuffer dst, int len) {
    if (len == 0) {
      return;
    }
    ByteBuffer buf = slotBuffers[laneId][slotIdx];
    buf.limit(srcOffset + len);
    buf.position(srcOffset);
    dst.put(buf);
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    mappingLock.writeLock().lock();
    try {
      UnixNative.unmap(basePtr, totalSize);
      UnixNative.closeQuietly(memfd);
      UnixNative.closeQuietly(controlSockFd);
    } finally {
      mappingLock.writeLock().unlock();
    }
  }
}
