/*
 * Copyright (c) 2025
 */

package me.zhanghai.android.files.provider.smb

import java.util.concurrent.ConcurrentHashMap

/**
 * Coordinates SMB directory watch behavior during heavy operations (e.g., large file transfers).
 * - pause/resume to temporarily suppress events for a directory
 * - busy marking to hint the watch service to use a lighter completion filter
 * - debounce configuration for throttling between successive watch requests
 */
internal object SmbWatchCoordinator {
    // Use path equality; keep simple counters to allow nesting.
    private val pausedCounts = ConcurrentHashMap<SmbPath, Int>()
    private val busyCounts = ConcurrentHashMap<SmbPath, Int>()

    fun pause(dir: SmbPath?) {
        if (dir == null) return
        pausedCounts.merge(dir, 1) { old, one -> old + one }
    }

    fun resume(dir: SmbPath?) {
        if (dir == null) return
        pausedCounts.computeIfPresent(dir) { _, v -> if (v <= 1) null else v - 1 }
    }

    fun markBusy(dir: SmbPath?) {
        if (dir == null) return
        busyCounts.merge(dir, 1) { old, one -> old + one }
    }

    fun unmarkBusy(dir: SmbPath?) {
        if (dir == null) return
        busyCounts.computeIfPresent(dir) { _, v -> if (v <= 1) null else v - 1 }
    }

    fun isPaused(dir: SmbPath): Boolean = pausedCounts.containsKey(dir)

    fun isBusy(dir: SmbPath): Boolean = busyCounts.containsKey(dir)

    val debounceMillis: Long =
        (System.getProperty("smb.watch.debounceMillis")?.toLongOrNull() ?: 400L)
            .coerceIn(0L, 2000L)
}
