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
import com.sun.jna.Native;
import com.sun.jna.NativeLong;
import com.sun.jna.Platform;
import com.sun.jna.Pointer;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Direct-mapped Linux 64-bit libc bindings for {@code AF_UNIX} blocking data-plane sockets, {@code
 * recvmsg(SCM_RIGHTS)} file descriptor passing, and {@code mmap}/{@code munmap}/{@code madvise}
 * shared memory without requiring JDK 16+ {@code UnixDomainSocketAddress}.
 */
final class UnixNative {

  static final int AF_UNIX = 1;
  static final int SOCK_STREAM = 1;
  static final int SOCK_CLOEXEC = 0x80000;

  static final int SOL_SOCKET = 1;
  static final int SO_SNDBUF = 7;
  static final int SO_RCVBUF = 8;
  static final int SCM_RIGHTS = 1;

  static final int MSG_NOSIGNAL = 0x4000;
  static final int MSG_CMSG_CLOEXEC = 0x40000000;

  static final int PROT_READ = 1;
  static final int MAP_SHARED = 1;
  static final int MADV_HUGEPAGE = 14;

  static final int EINTR = 4;
  static final int SHUT_RDWR = 2;

  private static final int SUN_PATH_MAX = 108;
  private static final int SOCKADDR_UN_SIZE = 2 + SUN_PATH_MAX;

  // Verified 64-bit Linux ABI offsets for struct iovec, struct msghdr, and struct cmsghdr.
  private static final int IOVEC_SIZE = 16;
  private static final int MSGHDR_SIZE = 56;
  private static final int MSGHDR_OFF_IOV = 16;
  private static final int MSGHDR_OFF_IOVLEN = 24;
  private static final int MSGHDR_OFF_CONTROL = 32;
  private static final int MSGHDR_OFF_CONTROLLEN = 40;
  private static final int CMSG_SPACE_FD = 24;
  private static final int CMSG_LEN_FD = 20;
  private static final int CMSG_OFF_LEVEL = 8;
  private static final int CMSG_OFF_TYPE = 12;
  private static final int CMSG_OFF_DATA = 16;

  private static final boolean SUPPORTED = Platform.isLinux() && Native.POINTER_SIZE == 8;
  private static final Throwable INIT_ERROR;

  static {
    Throwable err = null;
    if (SUPPORTED) {
      try {
        Native.register(UnixNative.class, Platform.C_LIBRARY_NAME);
      } catch (Throwable t) {
        err = t;
      }
    }
    INIT_ERROR = err;
  }

  private UnixNative() {}

  static boolean isSupported() {
    return SUPPORTED && INIT_ERROR == null;
  }

  static void ensureSupported() throws IOException {
    if (!SUPPORTED) {
      throw new IOException("Linux 64-bit native AF_UNIX/memfd support is unavailable on this OS");
    }
    if (INIT_ERROR != null) {
      throw new IOException("Failed to bind Linux libc via JNA", INIT_ERROR);
    }
  }

  private static native int socket(int domain, int type, int protocol);

  private static native int connect(int sockfd, byte[] addr, int addrlen);

  private static native int setsockopt(
      int sockfd, int level, int optname, int[] optval, int optlen);

  private static native NativeLong send(int sockfd, Pointer buf, NativeLong len, int flags);

  private static native NativeLong recv(int sockfd, Pointer buf, NativeLong len, int flags);

  private static native NativeLong recvmsg(int sockfd, Pointer msg, int flags);

  private static native Pointer mmap(
      Pointer addr, NativeLong length, int prot, int flags, int fd, NativeLong offset);

  private static native int munmap(Pointer addr, NativeLong length);

  private static native int madvise(Pointer addr, NativeLong length, int advice);

  private static native int close(int fd);

  private static native int shutdown(int sockfd, int how);

  /** Result of {@link #recvFd(int, byte[])}. */
  static final class RecvFdResult {
    final int fd;
    final int bytesRead;

    RecvFdResult(int fd, int bytesRead) {
      this.fd = fd;
      this.bytesRead = bytesRead;
    }
  }

  /** Connects a blocking {@code AF_UNIX} stream socket with tuned kernel send/receive buffers. */
  static int connectUnix(String socketPath, int sockBufBytes) throws IOException {
    ensureSupported();
    byte[] addr = new byte[SOCKADDR_UN_SIZE];
    addr[0] = (byte) (AF_UNIX & 0xFF);
    addr[1] = (byte) ((AF_UNIX >> 8) & 0xFF);

    int addrLen;
    if (socketPath.startsWith("@")) {
      byte[] nameBytes = socketPath.substring(1).getBytes(StandardCharsets.UTF_8);
      if (1 + nameBytes.length > SUN_PATH_MAX) {
        throw new IOException("Abstract Unix socket path exceeds 107 bytes: " + socketPath);
      }
      addr[2] = 0;
      System.arraycopy(nameBytes, 0, addr, 3, nameBytes.length);
      addrLen = 2 + 1 + nameBytes.length;
    } else {
      byte[] pathBytes = socketPath.getBytes(StandardCharsets.UTF_8);
      if (pathBytes.length >= SUN_PATH_MAX) {
        throw new IOException("Unix socket path exceeds 107 bytes: " + socketPath);
      }
      System.arraycopy(pathBytes, 0, addr, 2, pathBytes.length);
      addr[2 + pathBytes.length] = 0;
      addrLen = 2 + pathBytes.length + 1;
    }

    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
      throw errnoException("socket(AF_UNIX)");
    }

    boolean ok = false;
    try {
      if (sockBufBytes > 0) {
        int[] bufOpt = new int[] {sockBufBytes};
        setsockopt(fd, SOL_SOCKET, SO_SNDBUF, bufOpt, 4);
        setsockopt(fd, SOL_SOCKET, SO_RCVBUF, bufOpt, 4);
      }
      while (true) {
        int rc = connect(fd, addr, addrLen);
        if (rc == 0) {
          break;
        }
        int errno = Native.getLastError();
        if (errno == EINTR) {
          continue;
        }
        throw new IOException(
            "connect(" + socketPath + ") failed with errno=" + errno);
      }
      ok = true;
      return fd;
    } finally {
      if (!ok) {
        closeQuietly(fd);
      }
    }
  }

  /** Writes all {@code len} bytes from {@code buf} to {@code fd} using {@code MSG_NOSIGNAL}. */
  static void sendAll(int fd, Pointer buf, int len) throws IOException {
    int off = 0;
    while (off < len) {
      Pointer ptr = (off == 0) ? buf : buf.share(off);
      long n = send(fd, ptr, new NativeLong(len - off), MSG_NOSIGNAL).longValue();
      if (n > 0) {
        off += (int) n;
        continue;
      }
      if (n == 0) {
        throw new IOException("send() returned 0 bytes on AF_UNIX socket");
      }
      int errno = Native.getLastError();
      if (errno == EINTR) {
        continue;
      }
      throw new IOException("send() failed with errno=" + errno);
    }
  }

  /** Reads exactly {@code len} bytes into {@code buf} from {@code fd}, throwing on EOF. */
  static void recvFully(int fd, Pointer buf, int len) throws IOException {
    int off = 0;
    while (off < len) {
      Pointer ptr = (off == 0) ? buf : buf.share(off);
      long n = recv(fd, ptr, new NativeLong(len - off), 0).longValue();
      if (n > 0) {
        off += (int) n;
        continue;
      }
      if (n == 0) {
        throw new EOFException("Unexpected EOF reading from AF_UNIX data plane socket");
      }
      int errno = Native.getLastError();
      if (errno == EINTR) {
        continue;
      }
      throw new IOException("recv() failed with errno=" + errno);
    }
  }

  /**
   * Receives a fixed-length payload alongside an optional {@code SCM_RIGHTS} file descriptor using
   * {@code recvmsg(MSG_CMSG_CLOEXEC)}.
   */
  static RecvFdResult recvFd(int sockFd, byte[] payloadOut) throws IOException {
    ensureSupported();
    int totalBuf = MSGHDR_SIZE + IOVEC_SIZE + CMSG_SPACE_FD + payloadOut.length;
    Memory mem = new Memory(totalBuf);
    mem.clear();

    Pointer msgPtr = mem;
    Pointer iovPtr = mem.share(MSGHDR_SIZE);
    Pointer cmsgPtr = mem.share(MSGHDR_SIZE + IOVEC_SIZE);
    Pointer payloadPtr = mem.share(MSGHDR_SIZE + IOVEC_SIZE + CMSG_SPACE_FD);

    iovPtr.setPointer(0, payloadPtr);
    iovPtr.setLong(8, payloadOut.length);

    msgPtr.setPointer(MSGHDR_OFF_IOV, iovPtr);
    msgPtr.setLong(MSGHDR_OFF_IOVLEN, 1L);
    msgPtr.setPointer(MSGHDR_OFF_CONTROL, cmsgPtr);
    msgPtr.setLong(MSGHDR_OFF_CONTROLLEN, CMSG_SPACE_FD);

    long n;
    while (true) {
      n = recvmsg(sockFd, msgPtr, MSG_CMSG_CLOEXEC).longValue();
      if (n >= 0) {
        break;
      }
      int errno = Native.getLastError();
      if (errno == EINTR) {
        continue;
      }
      throw new IOException("recvmsg(SCM_RIGHTS) failed with errno=" + errno);
    }
    if (n == 0) {
      throw new EOFException("EOF on SHM control socket waiting for SCM_RIGHTS reply");
    }

    int received = (int) n;
    if (received < payloadOut.length) {
      recvFully(sockFd, payloadPtr.share(received), payloadOut.length - received);
      received = payloadOut.length;
    }
    payloadPtr.read(0, payloadOut, 0, payloadOut.length);

    int receivedFd = -1;
    long ctrlLen = msgPtr.getLong(MSGHDR_OFF_CONTROLLEN);
    if (ctrlLen >= CMSG_LEN_FD) {
      long cmsgLen = cmsgPtr.getLong(0);
      int level = cmsgPtr.getInt(CMSG_OFF_LEVEL);
      int type = cmsgPtr.getInt(CMSG_OFF_TYPE);
      if (cmsgLen >= CMSG_LEN_FD && level == SOL_SOCKET && type == SCM_RIGHTS) {
        receivedFd = cmsgPtr.getInt(CMSG_OFF_DATA);
      }
    }
    return new RecvFdResult(receivedFd, received);
  }

  /** Maps {@code totalSize} bytes of {@code fd} read-only with best-effort {@code MADV_HUGEPAGE}. */
  static Pointer mmapReadOnly(int fd, long totalSize) throws IOException {
    ensureSupported();
    Pointer base =
        mmap(Pointer.NULL, new NativeLong(totalSize), PROT_READ, MAP_SHARED, fd, new NativeLong(0));
    if (base == null || Pointer.nativeValue(base) == -1L) {
      throw errnoException("mmap(PROT_READ, MAP_SHARED, size=" + totalSize + ")");
    }
    // Best-effort THP hint to cut TLB misses on 2 GiB mappings; ignore non-fatal errors.
    madvise(base, new NativeLong(totalSize), MADV_HUGEPAGE);
    return base;
  }

  /** Unmaps a previously mapped shared-memory region. */
  static void unmap(Pointer base, long totalSize) {
    if (base != null && Pointer.nativeValue(base) != -1L && totalSize > 0L) {
      munmap(base, new NativeLong(totalSize));
    }
  }

  /** Closes an OS file descriptor, ignoring errors during teardown. */
  static void closeQuietly(int fd) {
    if (fd >= 0) {
      close(fd);
    }
  }

  /** Shuts down a blocking socket to immediately unblock a cancelled reader thread. */
  static void shutdownQuietly(int fd) {
    if (fd >= 0) {
      shutdown(fd, SHUT_RDWR);
    }
  }

  private static IOException errnoException(String op) {
    return new IOException(op + " failed with errno=" + Native.getLastError());
  }
}
