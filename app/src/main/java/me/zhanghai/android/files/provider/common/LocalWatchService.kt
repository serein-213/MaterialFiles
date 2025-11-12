/*
 * Copyright (c) 2022 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.common

import java8.nio.channels.SeekableByteChannel
import java8.nio.file.Path
import java8.nio.file.StandardWatchEventKinds
import java8.nio.file.WatchEvent
import me.zhanghai.android.files.provider.FileSystemProviders
import java.io.IOException
import java.io.OutputStream
import java.nio.ByteBuffer

class LocalWatchService : AbstractWatchService<LocalWatchKey>() {
    private val keys = mutableMapOf<Path, LocalWatchKey>()
    // Debounce map to suppress excessive ENTRY_MODIFY bursts during large writes (e.g., downloads).
    private val lastEmitMillis = mutableMapOf<Path, Long>()
    private val debounceMillis: Long =
        (System.getProperty("local.watch.debounceMillis")?.toLongOrNull() ?: 350L)
            .coerceIn(0L, 2000L)

    init {
        synchronized(services) { services.add(this) }
    }

    @Throws(IOException::class)
    fun register(
        path: Path,
        kinds: Array<WatchEvent.Kind<*>>,
        vararg modifiers: WatchEvent.Modifier
    ): LocalWatchKey {
        val kindSet = mutableSetOf<WatchEvent.Kind<*>>()
        for (kind in kinds) {
            when (kind) {
                StandardWatchEventKinds.ENTRY_CREATE, StandardWatchEventKinds.ENTRY_DELETE,
                StandardWatchEventKinds.ENTRY_MODIFY -> kindSet += kind
                // Ignored.
                StandardWatchEventKinds.OVERFLOW -> {}
                else -> throw UnsupportedOperationException(kind.name())
            }
        }
        for (modifier in modifiers) {
            throw UnsupportedOperationException(modifier.name())
        }
        synchronized(keys) {
            var key = keys[path]
            if (key != null) {
                key.kinds = kindSet
            } else {
                key = LocalWatchKey(this, path, kindSet)
                keys[path] = key
            }
            return key
        }
    }

    override fun cancel(key: LocalWatchKey) {
        synchronized(keys) { keys.remove(key.watchable())!! }
    }

    @Throws(IOException::class)
    override fun onClose() {
        synchronized(keys) { keys.clear() }
        synchronized(services) { services.remove(this) }
    }

    private fun onWatchEvent(path: Path, kind: WatchEvent.Kind<Path>) {
        val pathParent = path.parent
        synchronized(keys) {
            for ((keyPath, key) in keys) {
                if (keyPath == path || keyPath == pathParent) {
                    // Suppress events when the directory is paused.
                    if (LocalWatchCoordinator.isPaused(keyPath.parent)) {
                        continue
                    }
                    if (kind !in key.kinds) {
                        continue
                    }
                    if (FileSystemProviders.overflowWatchEvents) {
                        key.addEvent(StandardWatchEventKinds.OVERFLOW, null)
                    } else {
                        if (kind == StandardWatchEventKinds.ENTRY_MODIFY && debounceMillis > 0) {
                            val now = System.currentTimeMillis()
                            val last = lastEmitMillis[keyPath] ?: 0L
                            if (now - last < debounceMillis) {
                                // Skip bursty modify within debounce window
                                continue
                            }
                            lastEmitMillis[keyPath] = now
                        }
                        key.addEvent(kind, path)
                    }
                }
            }
        }
    }

    companion object {
        private val services = mutableSetOf<LocalWatchService>()

        fun onEntryCreated(path: Path) {
            onWatchEvent(path, StandardWatchEventKinds.ENTRY_CREATE)
        }

        fun onEntryDeleted(path: Path) {
            onWatchEvent(path, StandardWatchEventKinds.ENTRY_DELETE)
        }

        fun onEntryModified(path: Path) {
            onWatchEvent(path, StandardWatchEventKinds.ENTRY_MODIFY)
        }

        private fun onWatchEvent(path: Path, kind: WatchEvent.Kind<Path>) {
            synchronized(services) {
                services.forEach { it.onWatchEvent(path, kind) }
            }
        }
    }
}

fun NotifyEntryModifiedSeekableByteChannel(
    channel: SeekableByteChannel,
    path: Path
) : SeekableByteChannel =
    if (channel is ForceableChannel) {
        NotifyEntryModifiedForceableSeekableByteChannel(channel, path)
    } else {
        NotifyEntryModifiedNonForceableSeekableByteChannel(channel, path)
    }

private class NotifyEntryModifiedNonForceableSeekableByteChannel(
    channel: SeekableByteChannel,
    private val path: Path
) : DelegateNonForceableSeekableByteChannel(channel) {
    private val parent = path.parent
    private var paused = false
    override fun write(src: ByteBuffer): Int {
        if (!paused) {
            LocalWatchCoordinator.markBusy(parent)
            LocalWatchCoordinator.pause(parent)
            paused = true
        }
        return super.write(src)
    }

    override fun truncate(size: Long): SeekableByteChannel {
        if (!paused) {
            LocalWatchCoordinator.markBusy(parent)
            LocalWatchCoordinator.pause(parent)
            paused = true
        }
        return super.truncate(size)
    }

    override fun close() {
        super.close()
        // Emit a single coalesced modify and resume.
        LocalWatchService.onEntryModified(path)
        if (paused) {
            LocalWatchCoordinator.resume(parent)
            LocalWatchCoordinator.unmarkBusy(parent)
            paused = false
        }
    }
}

private class NotifyEntryModifiedForceableSeekableByteChannel(
    channel: SeekableByteChannel,
    private val path: Path
) : DelegateForceableSeekableByteChannel(channel) {
    private val parent = path.parent
    private var paused = false
    override fun write(src: ByteBuffer): Int {
        if (!paused) {
            LocalWatchCoordinator.markBusy(parent)
            LocalWatchCoordinator.pause(parent)
            paused = true
        }
        return super.write(src)
    }

    override fun truncate(size: Long): SeekableByteChannel {
        if (!paused) {
            LocalWatchCoordinator.markBusy(parent)
            LocalWatchCoordinator.pause(parent)
            paused = true
        }
        return super.truncate(size)
    }

    override fun close() {
        super.close()
        LocalWatchService.onEntryModified(path)
        if (paused) {
            LocalWatchCoordinator.resume(parent)
            LocalWatchCoordinator.unmarkBusy(parent)
            paused = false
        }
    }
}

class NotifyEntryModifiedOutputStream(
    outputStream: OutputStream,
    private val path: Path
) : DelegateOutputStream(outputStream) {
    private val parent = path.parent
    private var paused = false
    override fun write(b: Int) {
        if (!paused) {
            LocalWatchCoordinator.markBusy(parent)
            LocalWatchCoordinator.pause(parent)
            paused = true
        }
        super.write(b)
    }

    override fun write(b: ByteArray) {
        if (!paused) {
            LocalWatchCoordinator.markBusy(parent)
            LocalWatchCoordinator.pause(parent)
            paused = true
        }
        super.write(b)
    }

    override fun write(b: ByteArray, off: Int, len: Int) {
        if (!paused) {
            LocalWatchCoordinator.markBusy(parent)
            LocalWatchCoordinator.pause(parent)
            paused = true
        }
        super.write(b, off, len)
    }

    override fun flush() {
        // Avoid emitting per-flush modify while paused; still flush data.
        super.flush()
    }

    override fun close() {
        super.close()
        LocalWatchService.onEntryModified(path)
        if (paused) {
            LocalWatchCoordinator.resume(parent)
            LocalWatchCoordinator.unmarkBusy(parent)
            paused = false
        }
    }
}
