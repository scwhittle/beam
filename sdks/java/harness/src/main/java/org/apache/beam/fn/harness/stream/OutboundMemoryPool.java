/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.fn.harness.stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.MessageLite;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.CallOptions;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Channel;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ClientCall;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ClientInterceptor;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ForwardingClientCall;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ForwardingClientCallListener;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Metadata;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.MethodDescriptor;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Status;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Shared outbound memory pool coordinating gRPC streaming backpressure across multiple streams of
 * the same stream type (e.g., named data streams).
 *
 * <p>Each stream receives a dedicated per-stream reservation ({@link
 * #DEFAULT_PER_STREAM_RESERVED_BYTES} = 1 MiB, or {@code totalBytes} if configured smaller)
 * enforced directly via gRPC's {@code onReadyThreshold}, even if {@code N * perStreamReservedBytes}
 * exceeds {@code totalBytes}. When a stream stays within its dedicated reservation ({@code
 * !overflowActive && delegate.isReady()}), {@link ClientCall#isReady()} and {@link
 * ClientCall#sendMessage} delegate directly with zero pool locking or queuing.
 *
 * <p>Once a stream exceeds its dedicated reservation ({@code delegate.isReady() == false}),
 * additional messages are buffered in a per-stream FIFO overflow queue backed by byte-credit chunks
 * leased from the common pool ({@code max(0, totalBytes - N * perStreamReservedBytes)}). For {@code
 * N} active streams:
 *
 * <ul>
 *   <li>Each stream has a soft-reserved total target of {@code totalBytes / (2 * N)} bytes
 *       (corresponding to {@code max(0, totalBytes / (2 * N) - perStreamReservedBytes)} in the
 *       common pool), protected from being consumed by other streams.
 *   <li>The remaining common pool capacity (typically {@code totalBytes / 2} slop when {@code N *
 *       perStreamReservedBytes <= totalBytes / 2}) is allocated first-come, first-served.
 * </ul>
 *
 * <p>Whenever gRPC invokes {@link ClientCall.Listener#onReady()} (signaling queued bytes in gRPC
 * dropped below the 1 MiB reservation), messages drain incrementally from the overflow queue into
 * the delegate, immediately releasing those exact drained bytes back to the pool and waking
 * eligible waiting streams.
 */
@ThreadSafe
final class OutboundMemoryPool {
  /** Default solely-reserved outbound buffer per stream (1 MiB). */
  static final int DEFAULT_PER_STREAM_RESERVED_BYTES = 1024 * 1024;

  /** Maximum queued outbound bytes allowed for a single stream (1 GiB). */
  static final int MAX_PER_STREAM_QUEUED_BYTES = 1 << 30;

  /** Maximum credit chunk leased from the pool per acquisition (2 MiB). */
  static final long MAX_CHUNK_BYTES = 2L * 1024 * 1024;

  /** Minimum credit chunk leased from the pool (capped by per-stream reservation and available). */
  static final long MIN_CHUNK_BYTES = 64L * 1024;

  /**
   * Maximum messages drained per {@code sendLock} acquisition so a deep overflow queue cannot
   * starve the sender thread or delay returning drained memory to the pool.
   */
  static final int MAX_DRAIN_BATCH_MESSAGES = 1024;

  /** Maximum bytes drained per {@code sendLock} acquisition during background {@code onReady}. */
  static final long MAX_DRAIN_BATCH_BYTES = 8L * 1024 * 1024;

  /**
   * Maximum additional large messages (above 75% of {@code perStreamReservedBytes}, where 1 MiB
   * holds only a single message) allowed to pipeline into gRPC while {@code delegate.isReady()} is
   * {@code false}. Prevents stop-and-wait stalls on 1 MiB chunks while keeping in-flight gRPC bytes
   * tightly bounded and accounted in the pool.
   */
  static final int MAX_PIPELINED_LARGE_MESSAGES = 7;

  /** Upper bound on pipelined large-message bytes beyond {@code perStreamReservedBytes}. */
  static final long MAX_PIPELINED_LARGE_BYTES = 8L * 1024 * 1024;

  /** Length-prefixed gRPC frame header overhead per message (1 byte flag + 4 byte length). */
  static final long GRPC_FRAME_HEADER_BYTES = 5L;

  private final long totalBytes;
  private final int perStreamReservedBytes;
  private final long maxPerStreamBorrowedBytes;

  @GuardedBy("this")
  private final Set<StreamHandle> activeStreams =
      Collections.newSetFromMap(new IdentityHashMap<>());

  @GuardedBy("this")
  private final Set<StreamHandle> waitingStreams = new LinkedHashSet<>();

  @GuardedBy("this")
  private long commonPoolCapacity;

  @GuardedBy("this")
  private long softReservePerStream;

  @GuardedBy("this")
  private long slopCapacity;

  @GuardedBy("this")
  private long totalBorrowed;

  @GuardedBy("this")
  private long slopUsed;

  @GuardedBy("this")
  private long chunkSizeBytes;

  OutboundMemoryPool(long totalBytes) {
    this(totalBytes, (int) Math.min(DEFAULT_PER_STREAM_RESERVED_BYTES, totalBytes));
  }

  OutboundMemoryPool(long totalBytes, int perStreamReservedBytes) {
    checkArgument(totalBytes > 0, "totalBytes must be positive: %s", totalBytes);
    checkArgument(
        perStreamReservedBytes > 0 && perStreamReservedBytes <= MAX_PER_STREAM_QUEUED_BYTES,
        "perStreamReservedBytes must be in (0, %s]: %s",
        MAX_PER_STREAM_QUEUED_BYTES,
        perStreamReservedBytes);
    this.totalBytes = totalBytes;
    this.perStreamReservedBytes = perStreamReservedBytes;
    this.maxPerStreamBorrowedBytes =
        Math.max(0L, (long) MAX_PER_STREAM_QUEUED_BYTES - perStreamReservedBytes);
    this.commonPoolCapacity = totalBytes;
  }

  long getTotalBytes() {
    return totalBytes;
  }

  int getPerStreamReservedBytes() {
    return perStreamReservedBytes;
  }

  synchronized int getActiveStreamCount() {
    return activeStreams.size();
  }

  synchronized long getCommonPoolCapacity() {
    return commonPoolCapacity;
  }

  synchronized long getSoftReservePerStream() {
    return softReservePerStream;
  }

  synchronized long getSlopCapacity() {
    return slopCapacity;
  }

  synchronized long getTotalBorrowed() {
    return totalBorrowed;
  }

  synchronized long getSlopUsed() {
    return slopUsed;
  }

  /** Creates a {@link ClientInterceptor} backed by this shared memory pool. */
  ClientInterceptor newInterceptor() {
    return new SharedOutboundBufferInterceptor(this);
  }

  /** Per-stream accounting state tracked by {@link OutboundMemoryPool}. */
  static final class StreamHandle {
    private final Runnable readyNotifier;

    // Guarded by the owning OutboundMemoryPool monitor.
    private long borrowedBytes;
    private boolean registered;
    private boolean closed;
    private boolean waiting;

    StreamHandle(Runnable readyNotifier) {
      this.readyNotifier = readyNotifier;
    }

    long getBorrowedBytes(OutboundMemoryPool pool) {
      synchronized (pool) {
        return borrowedBytes;
      }
    }
  }

  void register(StreamHandle handle) {
    synchronized (this) {
      if (handle.closed || handle.registered) {
        return;
      }
      handle.registered = true;
      activeStreams.add(handle);
      recalculateLimitsLocked();
    }
  }

  void unregister(StreamHandle handle) {
    runNotifiers(unregisterCollectWaiters(handle));
  }

  @Nullable List<Runnable> unregisterCollectWaiters(StreamHandle handle) {
    synchronized (this) {
      if (handle.closed) {
        return null;
      }
      handle.closed = true;
      if (handle.waiting) {
        waitingStreams.remove(handle);
        handle.waiting = false;
      }
      if (!handle.registered) {
        return null;
      }
      handle.registered = false;
      activeStreams.remove(handle);
      if (handle.borrowedBytes > 0) {
        totalBorrowed -= handle.borrowedBytes;
        handle.borrowedBytes = 0L;
      }
      recalculateLimitsLocked();
      return drainWakeableWaitersLocked();
    }
  }

  long tryAcquireChunk(StreamHandle handle) {
    synchronized (this) {
      if (handle.closed || !handle.registered) {
        return 0L;
      }
      long desired = Math.min(chunkSizeBytes, availableForStreamLocked(handle));
      if (desired > 0) {
        adjustBorrowedLocked(handle, desired);
        if (handle.waiting) {
          waitingStreams.remove(handle);
          handle.waiting = false;
        }
        return desired;
      }
      if (!handle.waiting) {
        waitingStreams.add(handle);
        handle.waiting = true;
      }
      return 0L;
    }
  }

  void recordOverdraft(StreamHandle handle, long extraBytes) {
    if (extraBytes <= 0) {
      return;
    }
    synchronized (this) {
      if (handle.closed || !handle.registered) {
        return;
      }
      adjustBorrowedLocked(handle, extraBytes);
    }
  }

  void releaseBytes(StreamHandle handle, long bytes) {
    runNotifiers(releaseBytesCollectWaiters(handle, bytes));
  }

  @Nullable List<Runnable> releaseBytesCollectWaiters(StreamHandle handle, long bytes) {
    if (bytes <= 0) {
      return null;
    }
    synchronized (this) {
      if (handle.closed || !handle.registered) {
        return null;
      }
      long released = Math.min(bytes, handle.borrowedBytes);
      if (released <= 0) {
        return null;
      }
      adjustBorrowedLocked(handle, -released);
      return drainWakeableWaitersLocked();
    }
  }

  @GuardedBy("this")
  private long availableForStreamLocked(StreamHandle handle) {
    if (commonPoolCapacity <= 0) {
      return 0L;
    }
    long ownAvail = Math.max(0L, softReservePerStream - handle.borrowedBytes);
    long slopAvail = Math.max(0L, slopCapacity - slopUsed);
    long poolRemaining = Math.max(0L, commonPoolCapacity - totalBorrowed);
    long perStreamCapRemaining = Math.max(0L, maxPerStreamBorrowedBytes - handle.borrowedBytes);
    return Math.min(Math.min(ownAvail + slopAvail, poolRemaining), perStreamCapRemaining);
  }

  @GuardedBy("this")
  private void adjustBorrowedLocked(StreamHandle handle, long deltaBytes) {
    long oldSlop = Math.max(0L, handle.borrowedBytes - softReservePerStream);
    handle.borrowedBytes += deltaBytes;
    long newSlop = Math.max(0L, handle.borrowedBytes - softReservePerStream);
    totalBorrowed += deltaBytes;
    slopUsed += (newSlop - oldSlop);
  }

  @GuardedBy("this")
  private @Nullable List<Runnable> drainWakeableWaitersLocked() {
    if (waitingStreams.isEmpty()) {
      return null;
    }
    List<Runnable> toWake = null;
    Iterator<StreamHandle> iterator = waitingStreams.iterator();
    while (iterator.hasNext()) {
      StreamHandle waiter = iterator.next();
      if (waiter.closed || !waiter.registered) {
        iterator.remove();
        waiter.waiting = false;
        continue;
      }
      if (availableForStreamLocked(waiter) > 0) {
        iterator.remove();
        waiter.waiting = false;
        if (toWake == null) {
          toWake = new ArrayList<>();
        }
        toWake.add(waiter.readyNotifier);
      }
    }
    return toWake;
  }

  @GuardedBy("this")
  private void recalculateLimitsLocked() {
    int n = activeStreams.size();
    if (n == 0) {
      commonPoolCapacity = totalBytes;
      softReservePerStream = 0L;
      slopCapacity = 0L;
      slopUsed = 0L;
      chunkSizeBytes = 0L;
      return;
    }
    long totalReserved = (long) n * perStreamReservedBytes;
    commonPoolCapacity = Math.max(0L, totalBytes - totalReserved);
    long totalSoftTargetPerStream = totalBytes / (2L * n);
    softReservePerStream = Math.max(0L, totalSoftTargetPerStream - perStreamReservedBytes);
    slopCapacity = commonPoolCapacity - (long) n * softReservePerStream;
    long newSlopUsed = 0L;
    for (StreamHandle stream : activeStreams) {
      if (stream.borrowedBytes > softReservePerStream) {
        newSlopUsed += stream.borrowedBytes - softReservePerStream;
      }
    }
    slopUsed = newSlopUsed;
    chunkSizeBytes = computeChunkSizeBytesLocked(n);
  }

  @GuardedBy("this")
  private long computeChunkSizeBytesLocked(int n) {
    if (n <= 0 || commonPoolCapacity <= 0) {
      return 0L;
    }
    long target = commonPoolCapacity / (4L * n);
    long minChunk = Math.min(MIN_CHUNK_BYTES, perStreamReservedBytes);
    return Math.max(minChunk, Math.min(MAX_CHUNK_BYTES, target));
  }

  static void runNotifiers(@Nullable List<Runnable> notifiers) {
    if (notifiers == null) {
      return;
    }
    for (int i = 0, size = notifiers.size(); i < size; i++) {
      notifiers.get(i).run();
    }
  }

  static long estimateMessageSizeBytes(@Nullable Object message) {
    if (message instanceof MessageLite) {
      return ((MessageLite) message).getSerializedSize() + GRPC_FRAME_HEADER_BYTES;
    }
    return GRPC_FRAME_HEADER_BYTES;
  }

  private static final class SharedOutboundBufferInterceptor implements ClientInterceptor {
    private final OutboundMemoryPool pool;

    private SharedOutboundBufferInterceptor(OutboundMemoryPool pool) {
      this.pool = pool;
    }

    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
        MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
      if (method.getType().clientSendsOneMessage() || callOptions.getOnReadyThreshold() != null) {
        return next.newCall(method, callOptions);
      }
      ClientCall<ReqT, RespT> delegate =
          next.newCall(method, callOptions.withOnReadyThreshold(pool.getPerStreamReservedBytes()));
      if (pool.getTotalBytes() <= pool.getPerStreamReservedBytes()) {
        // Common pool capacity is always 0 when total <= per-stream reservation; no wrapper needed.
        return delegate;
      }
      return new PooledClientCall<>(delegate, pool);
    }
  }

  /**
   * Per-stream {@link ClientCall} wrapper coordinating a 1 MiB direct gRPC fast path with a shared
   * {@link OutboundMemoryPool}-backed FIFO overflow queue.
   *
   * <p>Lock hierarchy (strict DAG, deadlock-free):
   *
   * <ol>
   *   <li>{@code DirectStreamObserver.lock} (external caller)
   *   <li>{@code sendLock} -> {@code OutboundMemoryPool} monitor / {@code delegate.isReady()} /
   *       {@code delegate.sendMessage()}
   *   <li>{@code readyCallbackLock} (leaf lock serializing {@code Listener.onReady()} against
   *       cross-stream pool wakeups and {@code Listener.onClose()}; never acquired while holding
   *       {@code sendLock} or the pool monitor)
   * </ol>
   *
   * <p>Accounting invariant (whenever {@code sendLock} is unlocked): {@code handle.borrowedBytes ==
   * sum(overflowQueue message sizes) + localCreditRemaining + inFlightPoolBytes}.
   */
  private static final class PooledClientCall<ReqT, RespT>
      extends ForwardingClientCall.SimpleForwardingClientCall<ReqT, RespT> {
    private final OutboundMemoryPool pool;
    private final long largeMsgPipelineThreshold;
    private final Object readyCallbackLock;
    private final AtomicReference<@Nullable Listener<RespT>> delegateListenerRef;
    private final AtomicBoolean closed;
    private final AtomicBoolean listenerClosed;
    private final StreamHandle handle;

    private final ReentrantLock sendLock = new ReentrantLock();

    @GuardedBy("sendLock")
    private ArrayDeque<@NonNull ReqT> overflowQueue = new ArrayDeque<>();

    @GuardedBy("sendLock")
    private int overflowHighWaterMark;

    @GuardedBy("sendLock")
    private long localCreditRemaining;

    /**
     * Pool-borrowed bytes currently in flight inside gRPC beyond {@code perStreamReservedBytes}
     * (either oversized messages >= {@code perStreamReservedBytes + MIN_CHUNK_BYTES} or up to
     * {@link #MAX_PIPELINED_LARGE_MESSAGES} pipelined large messages). Released once {@code
     * delegate().isReady()} turns {@code true}.
     */
    @GuardedBy("sendLock")
    private long inFlightPoolBytes;

    @GuardedBy("sendLock")
    private int inFlightPipelinedMessages;

    @GuardedBy("sendLock")
    private boolean halfClosePending;

    @GuardedBy("sendLock")
    private boolean halfClosed;

    private volatile boolean startedReady;

    /**
     * True while this stream has queued overflow, unused leased chunk credit, or in-flight pool
     * bytes. When false, {@code isReady()}, {@code sendMessage()}, and {@code onReady()} bypass
     * {@code sendLock} and the pool entirely. Cleared under {@code sendLock} only after the last
     * queued message has finished {@code delegate().sendMessage(...)}.
     */
    private volatile boolean overflowActive;

    private final AtomicBoolean drainRequested = new AtomicBoolean();

    // Sender-thread-local hint from isReady() to sendMessage().
    private boolean delegateWasReady;

    private PooledClientCall(ClientCall<ReqT, RespT> delegate, OutboundMemoryPool pool) {
      super(delegate);
      this.pool = pool;
      this.largeMsgPipelineThreshold = (pool.getPerStreamReservedBytes() * 3L) / 4L;
      Object callbackLock = new Object();
      AtomicReference<@Nullable Listener<RespT>> listenerRef = new AtomicReference<>();
      AtomicBoolean closedFlag = new AtomicBoolean();
      AtomicBoolean listenerClosedFlag = new AtomicBoolean();
      this.readyCallbackLock = callbackLock;
      this.delegateListenerRef = listenerRef;
      this.closed = closedFlag;
      this.listenerClosed = listenerClosedFlag;
      this.handle =
          new StreamHandle(
              () -> {
                synchronized (callbackLock) {
                  @Nullable Listener<RespT> listener = listenerRef.get();
                  if (listener != null && !listenerClosedFlag.get() && !closedFlag.get()) {
                    listener.onReady();
                  }
                }
              });
    }

    @Override
    public void start(Listener<RespT> responseListener, Metadata headers) {
      this.delegateListenerRef.set(responseListener);
      pool.register(handle);
      try {
        super.start(
            new ForwardingClientCallListener.SimpleForwardingClientCallListener<RespT>(
                responseListener) {
              @Override
              public void onReady() {
                startedReady = true;
                if (overflowActive) {
                  drainRequested.set(true);
                  tryDrainOverflow();
                }
                synchronized (readyCallbackLock) {
                  if (!listenerClosed.get()) {
                    super.onReady();
                  }
                }
              }

              @Override
              public void onClose(Status status, Metadata trailers) {
                closeAndUnregister();
                synchronized (readyCallbackLock) {
                  listenerClosed.set(true);
                }
                super.onClose(status, trailers);
              }
            },
            headers);
      } catch (Throwable t) {
        closeAndUnregister();
        throw t;
      }
    }

    @Override
    public boolean isReady() {
      if (closed.get()) {
        return false;
      }
      if (!overflowActive && delegate().isReady()) {
        startedReady = true;
        delegateWasReady = true;
        return true;
      }
      if (!startedReady) {
        return false;
      }
      delegateWasReady = false;
      @Nullable List<Runnable> toWake = null;
      boolean ready = false;
      sendLock.lock();
      try {
        if (!closed.get()) {
          // Dekker barrier: publish overflowActive before checking delegate().isReady() so a
          // concurrent onReady() cannot miss newly leased chunk credit.
          overflowActive = true;
          if (delegate().isReady()) {
            startedReady = true;
            toWake = drainBatchLocked(MAX_DRAIN_BATCH_MESSAGES, MAX_DRAIN_BATCH_BYTES);
            if (overflowQueue.isEmpty() && delegate().isReady()) {
              delegateWasReady = true;
              ready = true;
            } else {
              ready = ensureLocalCreditLocked();
            }
          } else {
            ready = ensureLocalCreditLocked();
          }
          updateOverflowActiveLocked();
        }
      } finally {
        sendLock.unlock();
      }
      finishAfterSendLock(toWake);
      return ready;
    }

    @Override
    public void sendMessage(ReqT message) {
      if (!overflowActive && delegateWasReady) {
        delegate().sendMessage(message);
        long excess = estimateMessageSizeBytes(message) - pool.getPerStreamReservedBytes();
        if (excess >= MIN_CHUNK_BYTES) {
          recordInFlightOversized(excess);
        }
        return;
      }
      long size = estimateMessageSizeBytes(message);
      @Nullable List<Runnable> toWake = null;
      sendLock.lock();
      try {
        if (!closed.get()) {
          if (!overflowQueue.isEmpty() && delegate().isReady()) {
            // Drain a small bounded batch on the sender thread so the queue shrinks smoothly
            // without stalling the caller for a full drain cycle.
            toWake = drainBatchLocked(16, MAX_DRAIN_BATCH_BYTES);
          }
          // Dekker barrier: publish overflowActive before checking delegate().isReady() so a
          // concurrent onReady() cannot miss newly queued messages or in-flight pool bytes.
          overflowActive = true;
          if (overflowQueue.isEmpty() && delegate().isReady()) {
            toWake = mergeWaiters(toWake, sendDirectAndAccountExcessLocked(message, size));
          } else if (canPipelineLargeMessageLocked(size)) {
            toWake = mergeWaiters(toWake, sendPipelinedLargeLocked(message, size));
          } else {
            enqueueOverflowLocked(message, size);
          }
          updateOverflowActiveLocked();
        }
      } finally {
        sendLock.unlock();
      }
      finishAfterSendLock(toWake);
    }

    @Override
    public void halfClose() {
      @Nullable List<Runnable> toWake = null;
      boolean delegateHalfCloseNow = false;
      sendLock.lock();
      try {
        if (!halfClosed) {
          if (closed.get()) {
            halfClosed = true;
            delegateHalfCloseNow = true;
          } else {
            halfClosePending = true;
            toWake = drainBatchLocked(MAX_DRAIN_BATCH_MESSAGES, MAX_DRAIN_BATCH_BYTES);
            if (!overflowQueue.isEmpty() && delegate().isReady()) {
              drainRequested.set(true);
            }
          }
        }
      } finally {
        sendLock.unlock();
      }
      if (delegateHalfCloseNow) {
        delegate().halfClose();
      }
      finishAfterSendLock(toWake);
    }

    @Override
    public void cancel(@Nullable String message, @Nullable Throwable cause) {
      closeAndUnregister();
      super.cancel(message, cause);
    }

    private void recordInFlightOversized(long excess) {
      @Nullable List<Runnable> toWake = null;
      sendLock.lock();
      try {
        if (!closed.get()) {
          overflowActive = true;
          if (delegate().isReady()) {
            toWake = drainBatchLocked(MAX_DRAIN_BATCH_MESSAGES, MAX_DRAIN_BATCH_BYTES);
          } else {
            consumeCreditForLocked(excess);
            inFlightPoolBytes += excess;
          }
          updateOverflowActiveLocked();
        }
      } finally {
        sendLock.unlock();
      }
      finishAfterSendLock(toWake);
    }

    private void finishAfterSendLock(@Nullable List<Runnable> toWake) {
      runNotifiers(toWake);
      if (drainRequested.get() && !closed.get()) {
        tryDrainOverflow();
      }
    }

    @GuardedBy("sendLock")
    private @Nullable List<Runnable> sendDirectAndAccountExcessLocked(ReqT message, long size) {
      @Nullable List<Runnable> toWake = releaseInFlightPoolBytesLocked();
      delegate().sendMessage(message);
      long excess = size - pool.getPerStreamReservedBytes();
      if (excess >= MIN_CHUNK_BYTES && !delegate().isReady()) {
        consumeCreditForLocked(excess);
        inFlightPoolBytes += excess;
      }
      return toWake;
    }

    @GuardedBy("sendLock")
    private @Nullable List<Runnable> sendPipelinedLargeLocked(ReqT message, long size) {
      delegate().sendMessage(message);
      consumeCreditForLocked(size);
      inFlightPoolBytes += size;
      inFlightPipelinedMessages++;
      if (delegate().isReady()) {
        return releaseInFlightPoolBytesLocked();
      }
      return null;
    }

    @GuardedBy("sendLock")
    private void enqueueOverflowLocked(ReqT message, long size) {
      overflowQueue.addLast(checkNotNull(message, "message"));
      int qSize = overflowQueue.size();
      if (qSize > overflowHighWaterMark) {
        overflowHighWaterMark = qSize;
      }
      consumeCreditForLocked(size);
    }

    @GuardedBy("sendLock")
    private boolean canPipelineLargeMessageLocked(long size) {
      return overflowQueue.isEmpty()
          && size > largeMsgPipelineThreshold
          && inFlightPipelinedMessages < MAX_PIPELINED_LARGE_MESSAGES
          && inFlightPoolBytes + size <= MAX_PIPELINED_LARGE_BYTES;
    }

    @GuardedBy("sendLock")
    private void consumeCreditForLocked(long size) {
      if (size <= localCreditRemaining) {
        localCreditRemaining -= size;
      } else {
        long overdraft = size - localCreditRemaining;
        localCreditRemaining = 0L;
        pool.recordOverdraft(handle, overdraft);
      }
    }

    @GuardedBy("sendLock")
    private @Nullable List<Runnable> releaseInFlightPoolBytesLocked() {
      long toRelease = inFlightPoolBytes;
      inFlightPoolBytes = 0L;
      inFlightPipelinedMessages = 0;
      return toRelease > 0 ? pool.releaseBytesCollectWaiters(handle, toRelease) : null;
    }

    @GuardedBy("sendLock")
    private void updateOverflowActiveLocked() {
      overflowActive =
          !overflowQueue.isEmpty() || localCreditRemaining > 0 || inFlightPoolBytes > 0;
    }

    @GuardedBy("sendLock")
    private void shrinkOverflowQueueIfEmptyLocked() {
      if (overflowQueue.isEmpty() && overflowHighWaterMark > MAX_DRAIN_BATCH_MESSAGES) {
        // ArrayDeque never shrinks its backing array; release large spikes once drained.
        overflowQueue = new ArrayDeque<>();
        overflowHighWaterMark = 0;
      }
    }

    private static @Nullable List<Runnable> mergeWaiters(
        @Nullable List<Runnable> first, @Nullable List<Runnable> second) {
      if (first == null) {
        return second;
      }
      if (second != null) {
        first.addAll(second);
      }
      return first;
    }

    @GuardedBy("sendLock")
    private boolean ensureLocalCreditLocked() {
      if (localCreditRemaining > 0) {
        return true;
      }
      long granted = pool.tryAcquireChunk(handle);
      if (granted > 0) {
        localCreditRemaining = granted;
        return true;
      }
      return false;
    }

    private void tryDrainOverflow() {
      while (true) {
        if (!sendLock.tryLock()) {
          return;
        }
        @Nullable List<Runnable> toWake;
        boolean moreReadyToDrain;
        boolean handOffToWaiter = false;
        try {
          drainRequested.set(false);
          toWake = drainBatchLocked(MAX_DRAIN_BATCH_MESSAGES, MAX_DRAIN_BATCH_BYTES);
          moreReadyToDrain =
              !closed.get()
                  && (drainRequested.get() || (!overflowQueue.isEmpty() && delegate().isReady()));
          if (moreReadyToDrain && sendLock.hasQueuedThreads()) {
            // A thread is parked in sendLock.lock() and cannot proceed until unlock() below;
            // setting drainRequested before unlock() guarantees it continues draining after its
            // own critical section instead of starving behind repeated background batches.
            drainRequested.set(true);
            handOffToWaiter = true;
          }
        } finally {
          sendLock.unlock();
        }
        runNotifiers(toWake);
        if (handOffToWaiter || closed.get() || (!moreReadyToDrain && !drainRequested.get())) {
          return;
        }
      }
    }

    @GuardedBy("sendLock")
    private @Nullable List<Runnable> drainBatchLocked(int maxMessages, long maxBytes) {
      if (closed.get()) {
        return null;
      }
      long bytesToRelease = 0L;
      if (inFlightPoolBytes > 0 && delegate().isReady()) {
        bytesToRelease += inFlightPoolBytes;
        inFlightPoolBytes = 0L;
        inFlightPipelinedMessages = 0;
      }
      int drainedMessages = 0;
      long drainedBytes = 0L;
      while (!overflowQueue.isEmpty()
          && !closed.get()
          && drainedMessages < maxMessages
          && drainedBytes < maxBytes) {
        if (!delegate().isReady()) {
          @Nullable ReqT next = overflowQueue.peekFirst();
          if (next == null) {
            break;
          }
          long nextSize = estimateMessageSizeBytes(next);
          if (nextSize <= largeMsgPipelineThreshold
              || inFlightPipelinedMessages >= MAX_PIPELINED_LARGE_MESSAGES
              || inFlightPoolBytes + nextSize > MAX_PIPELINED_LARGE_BYTES) {
            break;
          }
          overflowQueue.pollFirst();
          delegate().sendMessage(next);
          inFlightPoolBytes += nextSize;
          inFlightPipelinedMessages++;
          drainedMessages++;
          drainedBytes += nextSize;
          continue;
        }
        @Nullable ReqT msg = overflowQueue.pollFirst();
        if (msg == null) {
          break;
        }
        long msgSize = estimateMessageSizeBytes(msg);
        delegate().sendMessage(msg);
        drainedMessages++;
        drainedBytes += msgSize;
        long excess = msgSize - pool.getPerStreamReservedBytes();
        if (excess >= MIN_CHUNK_BYTES && !delegate().isReady()) {
          inFlightPoolBytes += excess;
          bytesToRelease += pool.getPerStreamReservedBytes();
        } else {
          bytesToRelease += msgSize;
        }
      }
      if (overflowQueue.isEmpty()) {
        shrinkOverflowQueueIfEmptyLocked();
        if (halfClosePending && !halfClosed && !closed.get()) {
          halfClosed = true;
          delegate().halfClose();
        }
        if (delegate().isReady()) {
          if (inFlightPoolBytes > 0) {
            bytesToRelease += inFlightPoolBytes;
            inFlightPoolBytes = 0L;
            inFlightPipelinedMessages = 0;
          }
          if (localCreditRemaining > 0) {
            bytesToRelease += localCreditRemaining;
            localCreditRemaining = 0L;
          }
        }
      }
      updateOverflowActiveLocked();
      return bytesToRelease > 0 ? pool.releaseBytesCollectWaiters(handle, bytesToRelease) : null;
    }

    private void closeAndUnregister() {
      if (!closed.compareAndSet(false, true)) {
        return;
      }
      @Nullable List<Runnable> toWake;
      sendLock.lock();
      try {
        overflowQueue = new ArrayDeque<>();
        overflowHighWaterMark = 0;
        localCreditRemaining = 0L;
        inFlightPoolBytes = 0L;
        inFlightPipelinedMessages = 0;
        halfClosePending = false;
        overflowActive = false;
        toWake = pool.unregisterCollectWaiters(handle);
      } finally {
        sendLock.unlock();
      }
      runNotifiers(toWake);
    }
  }
}
