/*
 * Copyright (c) 2020 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.smb.client

import com.hierynomus.mserref.NtStatus
import com.hierynomus.msfscc.fileinformation.FileStandardInformation
import com.hierynomus.mssmb2.SMBApiException
import com.hierynomus.smbj.common.SMBRuntimeException
import com.hierynomus.smbj.io.ByteChunkProvider
import com.hierynomus.smbj.share.File
import com.hierynomus.smbj.share.FileAccessor
import me.zhanghai.android.files.provider.smb.SmbPath
import me.zhanghai.android.files.provider.smb.SmbWatchCoordinator
import me.zhanghai.android.files.provider.common.AbstractFileByteChannel
import me.zhanghai.android.files.provider.common.EMPTY
import me.zhanghai.android.files.provider.common.map
import me.zhanghai.android.files.util.closeSafe
import me.zhanghai.android.files.util.findCauseByClass
import java.io.IOException
import java.io.InterruptedIOException
import java.nio.ByteBuffer
import java.nio.channels.AsynchronousCloseException
import java.nio.channels.ClosedByInterruptException
import java.util.concurrent.ExecutionException
import java.util.concurrent.Future
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import java.util.concurrent.ExecutorCompletionService
import java.util.concurrent.ConcurrentHashMap

class FileByteChannel(
    private val file: File,
    isAppend: Boolean,
    private val clientPath: Client.Path? = null // optional path reference for watcher coordination
// Cancelling reads leads to TransportException: Received response with unknown sequence number
) : AbstractFileByteChannel(isAppend, shouldCancelRead = false) {
    private val targetDir: SmbPath? = (clientPath as? SmbPath)?.parent
    @Volatile
    private var watchPaused = false
    @Throws(IOException::class)
    override fun onReadAsync(position: Long, size: Int, timeoutMillis: Long): Future<ByteBuffer> {
        // Pipelined concurrent SMB2 READ requests aggregated into a single buffer.
        return READ_EXECUTOR.submit(Callable<ByteBuffer> {
            val chunkSize = currentReadChunkSize.coerceAtMost(size)
            val inFlight = currentReadInFlight().coerceAtMost((size + chunkSize - 1) / chunkSize)

            data class Seg(val relOff: Int, val len: Int, val future: Future<out Any>)

            val segments = ArrayList<Seg>(inFlight)
            var submitted = 0
            var relative = 0
            fun submitOne() {
                if (relative >= size) return
                val len = (size - relative).coerceAtMost(chunkSize)
                val off = position + relative
                val start = System.nanoTime()
                val fut = try {
                    FileAccessor.readAsync(file, off, len)
                } catch (e: SMBRuntimeException) {
                    throw e.toIOException()
                }
                segments += Seg(relative, len, fut)
                submitted++
                relative += len
            }
            repeat(inFlight) { submitOne() }

            val resultBuf = ByteArray(size)
            var contiguous = 0
            var eofReached = false
            for (i in 0 until submitted) {
                val seg = segments[i]
                val response = try {
                    @Suppress("UNCHECKED_CAST")
                    (seg.future as Future<com.hierynomus.mssmb2.messages.SMB2ReadResponse>).get()
                } catch (e: ExecutionException) {
                    val cause = e.cause
                    when (cause) {
                        is SMBRuntimeException -> throw cause.toIOException()
                        is IOException -> throw cause
                        else -> throw IOException(cause ?: e)
                    }
                } catch (e: InterruptedException) {
                    throw InterruptedIOException().apply { initCause(e) }
                }

                when (response.header.statusCode) {
                    NtStatus.STATUS_END_OF_FILE.value -> {
                        eofReached = true
                    }
                    NtStatus.STATUS_SUCCESS.value -> {
                        val data = response.data
                        if (data.isNotEmpty()) {
                            System.arraycopy(
                                data, 0, resultBuf, seg.relOff, data.size.coerceAtMost(seg.len)
                            )
                            // Only advance contiguous if this segment starts exactly at the
                            // current contiguous frontier.
                            if (seg.relOff == contiguous) {
                                contiguous += data.size.coerceAtMost(seg.len)
                            }
                            recordRead(data.size.coerceAtMost(seg.len), System.nanoTime())
                        } else {
                            eofReached = true
                        }
                    }
                    else -> throw SMBApiException(response.header, "Read failed for $this")
                        .toIOException()
                }

                // Backfill pipeline if we still need more and haven't exhausted request window.
                if (!eofReached && relative < size) submitOne()

                if (eofReached) {
                    // Cancel remaining segments if any.
                    for (j in i + 1 until submitted) {
                        segments[j].future.cancel(true)
                    }
                    break
                }
            }
            if (contiguous == 0) {
                ByteBuffer::class.EMPTY
            } else {
                ByteBuffer.wrap(resultBuf, 0, contiguous)
            }
        })
    }

    @Throws(IOException::class)
    override fun onWrite(position: Long, source: ByteBuffer) {
        // Engage performance locks for duration of a large streaming write.
        if (!watchPaused) {
            me.zhanghai.android.files.provider.common.NetworkTransferPower.begin()
        }
        if (!watchPaused && source.hasRemaining()) {
            SmbWatchCoordinator.markBusy(targetDir)
            SmbWatchCoordinator.pause(targetDir)
            watchPaused = true
        }
        // Pipelined concurrent SMB2 WRITE requests.
        val completion = ExecutorCompletionService<Int>(WRITE_EXECUTOR)
        val futures = ArrayDeque<Future<Int>>()
        val bufferByFuture = ConcurrentHashMap<Future<Int>, ByteArray>()
        var relativeOffset = 0L
        var successSinceAdapt = 0
        try {
            while (source.hasRemaining()) {
                // Fill pipeline up to currentMaxInFlight
                while (futures.size < currentMaxInFlight && source.hasRemaining()) {
                    val len = source.remaining().coerceAtMost(currentWriteChunkSize)
                    val data = BufferPool.acquire(len)
                    // Read exactly len into reusable buffer.
                    source.get(data, 0, len)
                    val chunkOffset = position + relativeOffset
                    relativeOffset += len
                    val provider = ByteArrayChunkProvider(data, len, chunkOffset)
                    // Keep the buffer mapped to future so we can recycle after completion.
                    val start = System.nanoTime()
                    val submitted = completion.submit(Callable<Int> {
                        try {
                            file.write(provider).also { written ->
                                recordWrite(written, System.nanoTime() - start)
                            }
                        } catch (e: SMBRuntimeException) {
                            throw e
                        }
                    })
                    futures += submitted
                    bufferByFuture[submitted] = data
                }
                // Consume one completed future to keep memory bounded
                if (futures.isNotEmpty()) {
                    val future = completion.take()
                    try {
                        future.get()
                        if (consecutiveResourceErrors > 0) consecutiveResourceErrors = 0
                        // Successful completion; consider ramping concurrency up gradually.
                        successSinceAdapt++
                        if (successSinceAdapt >= ADAPT_SUCCESS_THRESHOLD) {
                            if (currentMaxInFlight < MAX_IN_FLIGHT_MAX) currentMaxInFlight++
                            if (currentWriteChunkSize < MAX_WRITE_CHUNK_SIZE) {
                                currentWriteChunkSize = (currentWriteChunkSize + CHUNK_STEP_SIZE)
                                    .coerceAtMost(MAX_WRITE_CHUNK_SIZE)
                            }
                            successSinceAdapt = 0
                        }
                    } catch (e: ExecutionException) {
                        val cause = e.cause
                        if (cause is SMBRuntimeException && isResourceError(cause)) {
                            consecutiveResourceErrors++
                            adaptConcurrencyDown()
                            adaptChunkDown()
                            successSinceAdapt = 0
                        }
                        when (cause) {
                            is SMBRuntimeException -> throw cause.toIOException()
                            is IOException -> throw cause
                            else -> throw IOException(cause ?: e)
                        }
                    }
                    futures.removeFirst()
                    bufferByFuture.remove(future)?.let { BufferPool.recycle(it) }
                }
            }
            // Drain remaining futures
            repeat(futures.size) {
                val future = completion.take()
                try {
                    future.get()
                    if (consecutiveResourceErrors > 0) consecutiveResourceErrors = 0
                    successSinceAdapt++
                    if (successSinceAdapt >= ADAPT_SUCCESS_THRESHOLD) {
                        if (currentMaxInFlight < MAX_IN_FLIGHT_MAX) currentMaxInFlight++
                        if (currentWriteChunkSize < MAX_WRITE_CHUNK_SIZE) {
                            currentWriteChunkSize = (currentWriteChunkSize + CHUNK_STEP_SIZE)
                                .coerceAtMost(MAX_WRITE_CHUNK_SIZE)
                        }
                        successSinceAdapt = 0
                    }
                } catch (e: ExecutionException) {
                    val cause = e.cause
                    if (cause is SMBRuntimeException && isResourceError(cause)) {
                        consecutiveResourceErrors++
                        adaptConcurrencyDown()
                        adaptChunkDown()
                        successSinceAdapt = 0
                    }
                    when (cause) {
                        is SMBRuntimeException -> throw cause.toIOException()
                        is IOException -> throw cause
                        else -> throw IOException(cause ?: e)
                    }
                }
                bufferByFuture.remove(future)?.let { BufferPool.recycle(it) }
            }
        } catch (e: InterruptedException) {
            throw InterruptedIOException().apply { initCause(e) }
        }
    }

    @Throws(IOException::class)
    override fun onTruncate(size: Long) {
        try {
            file.setLength(size)
        } catch (e: SMBRuntimeException) {
            throw e.toIOException()
        }
    }

    @Throws(IOException::class)
    override fun onSize(): Long =
        try {
            file.getFileInformation(FileStandardInformation::class.java).endOfFile
        } catch (e: SMBRuntimeException) {
            throw e.toIOException()
        }

    @Throws(IOException::class)
    override fun onForce(metaData: Boolean) {
        try {
            file.flush()
        } catch (e: SMBRuntimeException) {
            throw e.toIOException()
        }
    }

    private fun SMBRuntimeException.toIOException(): IOException =
        when {
            findCauseByClass<SMBApiException>()
                .let { it != null && it.status == NtStatus.STATUS_FILE_CLOSED } -> {
                setClosed()
                AsynchronousCloseException().apply { initCause(this@toIOException) }
            }
            findCauseByClass<InterruptedException>() != null -> {
                closeSafe()
                ClosedByInterruptException().apply { initCause(this@toIOException) }
            }
            else -> IOException(this)
        }

    @Throws(IOException::class)
    override fun onClose() {
        try {
            file.close()
        } catch (e: SMBRuntimeException) {
            throw when {
                e.findCauseByClass<InterruptedException>() != null ->
                    InterruptedIOException().apply { initCause(e) }
                else -> IOException(e)
            }
        } finally {
            if (watchPaused) {
                SmbWatchCoordinator.resume(targetDir)
                SmbWatchCoordinator.unmarkBusy(targetDir)
                watchPaused = false
            }
            me.zhanghai.android.files.provider.common.NetworkTransferPower.end()
        }
    }

    // Removed old ByteBufferChunkProvider (single-write) in favor of chunked parallel provider.
}

private class ByteArrayChunkProvider(
    private val data: ByteArray,
    private val limit: Int,
    offset: Long
) : ByteChunkProvider() {
    private var pos = 0

    init {
        this.offset = offset
    }

    override fun isAvailable(): Boolean = pos < limit

    override fun bytesLeft(): Int = limit - pos

    override fun prepareWrite(maxBytesToPrepare: Int) {}

    override fun getChunk(chunk: ByteArray): Int {
        val length = chunk.size.coerceAtMost(limit - pos)
        System.arraycopy(data, pos, chunk, 0, length)
        pos += length
        return length
    }
}

// Tunable parameters (can also be overridden by system properties for experimentation):
private val MIN_WRITE_CHUNK_SIZE: Int = 256 * 1024
private val MAX_WRITE_CHUNK_SIZE: Int = (
    System.getProperty("smb.maxWriteChunkSize")?.toIntOrNull()
    ?: (12 * 1024 * 1024) // increase default max to 12 MiB for higher bandwidth links
).coerceAtLeast(MIN_WRITE_CHUNK_SIZE)
private val CHUNK_STEP_SIZE: Int = 512 * 1024
@Volatile
private var currentWriteChunkSize: Int = (
    System.getProperty("smb.writeChunkSize")?.toIntOrNull()
        ?: (2 * 1024 * 1024) // start a bit larger (2 MiB)
).coerceIn(MIN_WRITE_CHUNK_SIZE, MAX_WRITE_CHUNK_SIZE)

// Maximum thread pool size; actual dynamic concurrency starts at currentMaxInFlight and may shrink.
private val CPU_CORES = Runtime.getRuntime().availableProcessors().coerceAtLeast(2)
private val MAX_IN_FLIGHT_MAX: Int = (
    System.getProperty("smb.maxInFlight")?.toIntOrNull()
    ?: 48 // push upper bound higher for high bandwidth-delay product
).coerceIn(2, 64)

@Volatile
private var currentMaxInFlight = minOf(24, MAX_IN_FLIGHT_MAX) // start with more parallel requests

private val WRITE_EXECUTOR = Executors.newFixedThreadPool(MAX_IN_FLIGHT_MAX)
private val READ_EXECUTOR = Executors.newFixedThreadPool(MAX_IN_FLIGHT_MAX)

// Simple adaptive backoff: on resource related SMB errors reduce concurrency (never below 2).
@Volatile
private var consecutiveResourceErrors = 0

// After N successful completions without resource errors, ramp concurrency up by 1.
private const val ADAPT_SUCCESS_THRESHOLD = 32 // require more successes before scaling further

// Simple reusable buffer pool to reduce GC churn during large transfers.
private object BufferPool {
    private val buckets = HashMap<Int, ArrayDeque<ByteArray>>()
    private const val PER_SIZE_LIMIT_MULTIPLIER = 3 // allow a bit more buffering per size bucket

    @Synchronized fun acquire(size: Int): ByteArray {
        val bucket = buckets[size]
        return if (bucket != null && bucket.isNotEmpty()) bucket.removeFirst() else ByteArray(size)
    }
    @Synchronized fun recycle(buf: ByteArray) {
        val size = buf.size
        val bucket = buckets.getOrPut(size) { ArrayDeque() }
        val limit = (MAX_IN_FLIGHT_MAX * PER_SIZE_LIMIT_MULTIPLIER).coerceAtLeast(4)
        if (bucket.size < limit) bucket.addLast(buf)
    }
}

private fun isResourceError(e: SMBRuntimeException): Boolean {
    val msg = e.message ?: return false
    // Heuristic match; SMBApiException exposes status but we avoid deep reflection.
    return msg.contains("INSUFF", true) || msg.contains("RESOURCE", true) || msg.contains("NO_MEMORY", true)
        || msg.contains("CREDIT", true)
}

private fun adaptConcurrencyDown() {
    if (currentMaxInFlight > 2 && consecutiveResourceErrors >= 2) {
        val newValue = (currentMaxInFlight / 2).coerceAtLeast(2)
        currentMaxInFlight = newValue
        consecutiveResourceErrors = 0
    }
}

private fun adaptChunkDown() {
    if (currentWriteChunkSize > MIN_WRITE_CHUNK_SIZE) {
        currentWriteChunkSize = (currentWriteChunkSize / 2).coerceAtLeast(MIN_WRITE_CHUNK_SIZE)
    }
}

// Read tunables
private val MIN_READ_CHUNK_SIZE: Int = 256 * 1024
private val MAX_READ_CHUNK_SIZE: Int = (
    System.getProperty("smb.maxReadChunkSize")?.toIntOrNull()
        ?: (12 * 1024 * 1024)
).coerceAtLeast(MIN_READ_CHUNK_SIZE)
@Volatile
private var currentReadChunkSize: Int = (
    System.getProperty("smb.readChunkSize")?.toIntOrNull() ?: (2 * 1024 * 1024)
).coerceIn(MIN_READ_CHUNK_SIZE, MAX_READ_CHUNK_SIZE)
@Volatile
private var readInFlightConfigured: Int = (
    System.getProperty("smb.readInFlight")?.toIntOrNull() ?: 24
).coerceIn(2, MAX_IN_FLIGHT_MAX)

@Synchronized
private fun currentReadInFlight(): Int = minOf(readInFlightConfigured, MAX_IN_FLIGHT_MAX)

// Simple throughput stats & adaptive read scaling.
@Volatile private var lastStatsTimestamp = System.nanoTime()
@Volatile private var bytesWrittenSinceLast = 0L
@Volatile private var bytesReadSinceLast = 0L
@Volatile private var avgWriteLatencyNanos = 0L
@Volatile private var avgReadLatencyNanos = 0L
@Volatile private var successWriteOps = 0
@Volatile private var successReadOps = 0

private const val STATS_INTERVAL_NANOS = 1_000_000_000L
private const val LATENCY_SMOOTHING = 6 // moving average weight

private fun recordWrite(bytes: Int, latencyNanos: Long) {
    bytesWrittenSinceLast += bytes
    successWriteOps++
    avgWriteLatencyNanos = if (avgWriteLatencyNanos == 0L) latencyNanos else ((avgWriteLatencyNanos * (LATENCY_SMOOTHING - 1) + latencyNanos) / LATENCY_SMOOTHING)
    maybeEmitStatsAndAdapt()
}
private fun recordRead(bytes: Int, latencyNanos: Long) {
    bytesReadSinceLast += bytes
    successReadOps++
    avgReadLatencyNanos = if (avgReadLatencyNanos == 0L) latencyNanos else ((avgReadLatencyNanos * (LATENCY_SMOOTHING - 1) + latencyNanos) / LATENCY_SMOOTHING)
    maybeEmitStatsAndAdapt()
}

private fun maybeEmitStatsAndAdapt() {
    val now = System.nanoTime()
    val delta = now - lastStatsTimestamp
    if (delta < STATS_INTERVAL_NANOS) return
    val seconds = delta / 1_000_000_000.0
    val writeMBps = (bytesWrittenSinceLast / seconds) / (1024 * 1024)
    val readMBps = (bytesReadSinceLast / seconds) / (1024 * 1024)
    if (System.getProperty("smb.stats") == "true") {
        System.err.println("[SMB] write=${"%.1f".format(writeMBps)}MB/s inFlight=$currentMaxInFlight chunk=${currentWriteChunkSize/1024}KiB latency=${avgWriteLatencyNanos/1_000_000}ms read=${"%.1f".format(readMBps)}MB/s rChunk=${currentReadChunkSize/1024}KiB rLatency=${avgReadLatencyNanos/1_000_000}ms")
    }
    // Adapt read concurrency & chunk: if latency is low and throughput < desired threshold, try scaling.
    val desiredMBps = System.getProperty("smb.targetMBps")?.toDoubleOrNull() ?: 60.0
    // Aggressive scale-up logic: if throughput is far below target and latency low, jump instead of incremental.
    if (avgReadLatencyNanos < 25_000_000L) { // <25ms
        when {
            readMBps < desiredMBps * 0.3 && currentMaxInFlight + 4 <= MAX_IN_FLIGHT_MAX -> {
                currentMaxInFlight += 4
            }
            readMBps < desiredMBps * 0.45 && currentMaxInFlight + 2 <= MAX_IN_FLIGHT_MAX -> {
                currentMaxInFlight += 2
            }
            readMBps < desiredMBps * 0.6 && currentMaxInFlight < MAX_IN_FLIGHT_MAX -> {
                currentMaxInFlight++
            }
        }
        if (readMBps < desiredMBps * 0.6 && currentReadChunkSize < MAX_READ_CHUNK_SIZE) {
            // Increase chunk more aggressively early on.
            currentReadChunkSize = (currentReadChunkSize + CHUNK_STEP_SIZE * 2).coerceAtMost(MAX_READ_CHUNK_SIZE)
        }
    }
    if (avgWriteLatencyNanos < 25_000_000L) {
        when {
            writeMBps < desiredMBps * 0.3 && currentMaxInFlight + 4 <= MAX_IN_FLIGHT_MAX -> {
                currentMaxInFlight += 4
            }
            writeMBps < desiredMBps * 0.45 && currentMaxInFlight + 2 <= MAX_IN_FLIGHT_MAX -> {
                currentMaxInFlight += 2
            }
            writeMBps < desiredMBps * 0.6 && currentMaxInFlight < MAX_IN_FLIGHT_MAX -> {
                currentMaxInFlight++
            }
        }
        if (writeMBps < desiredMBps * 0.6 && currentWriteChunkSize < MAX_WRITE_CHUNK_SIZE) {
            currentWriteChunkSize = (currentWriteChunkSize + CHUNK_STEP_SIZE * 2).coerceAtMost(MAX_WRITE_CHUNK_SIZE)
        }
    }
    // If latency grows high reduce concurrency first, then chunk.
    if (avgReadLatencyNanos > 120_000_000L) { // >120ms high latency backoff
        if (currentMaxInFlight > 4) currentMaxInFlight = (currentMaxInFlight * 3 / 4).coerceAtLeast(4)
        if (currentReadChunkSize > MIN_READ_CHUNK_SIZE * 2) currentReadChunkSize = (currentReadChunkSize / 2).coerceAtLeast(MIN_READ_CHUNK_SIZE * 2)
    }
    if (avgWriteLatencyNanos > 120_000_000L) {
        if (currentMaxInFlight > 4) currentMaxInFlight = (currentMaxInFlight * 3 / 4).coerceAtLeast(4)
        if (currentWriteChunkSize > MIN_WRITE_CHUNK_SIZE * 2) currentWriteChunkSize = (currentWriteChunkSize / 2).coerceAtLeast(MIN_WRITE_CHUNK_SIZE * 2)
    }
    // Reset counters.
    bytesWrittenSinceLast = 0
    bytesReadSinceLast = 0
    successWriteOps = 0
    successReadOps = 0
    lastStatsTimestamp = now
}
