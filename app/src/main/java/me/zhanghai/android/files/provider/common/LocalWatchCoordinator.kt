package me.zhanghai.android.files.provider.common

import java8.nio.file.Path
import java.util.concurrent.ConcurrentHashMap

/**
 * Coordinate local directory watch during heavy writes (e.g., downloading to local):
 * - pause/resume per directory (Path)
 * - busy flag for potential UI hints
 */
internal object LocalWatchCoordinator {
    private val pausedCounts = ConcurrentHashMap<Path, Int>()
    private val busyCounts = ConcurrentHashMap<Path, Int>()

    fun pause(dir: Path?) {
        if (dir == null) return
        pausedCounts.merge(dir, 1) { a, b -> a + b }
    }

    fun resume(dir: Path?) {
        if (dir == null) return
        pausedCounts.computeIfPresent(dir) { _, v -> if (v <= 1) null else v - 1 }
    }

    fun isPaused(dir: Path?): Boolean = dir != null && pausedCounts.containsKey(dir)

    fun markBusy(dir: Path?) {
        if (dir == null) return
        busyCounts.merge(dir, 1) { a, b -> a + b }
    }

    fun unmarkBusy(dir: Path?) {
        if (dir == null) return
        busyCounts.computeIfPresent(dir) { _, v -> if (v <= 1) null else v - 1 }
    }
}
