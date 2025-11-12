package me.zhanghai.android.files.provider.common

import android.net.wifi.WifiManager
import android.os.PowerManager
import me.zhanghai.android.files.app.application

/**
 * Keeps CPU 和 Wi‑Fi 在高性能模式，避免大文件传输期间降频或休眠导致吞吐下降。
 * 引用计数保护：多处并发传输可安全调用 begin()/end()。
 */
internal object NetworkTransferPower {
    @Volatile private var refCount = 0
    @Volatile private var wifiLock: WifiManager.WifiLock? = null
    @Volatile private var wakeLock: PowerManager.WakeLock? = null

    @Synchronized fun begin() {
        if (refCount == 0) {
            try {
                val wifi = application.getSystemService(WifiManager::class.java)
                wifiLock = wifi.createWifiLock(WifiManager.WIFI_MODE_FULL_HIGH_PERF, "MaterialFiles:transfer").apply {
                    setReferenceCounted(false)
                    acquire()
                }
            } catch (_: Throwable) {}
            try {
                val pm = application.getSystemService(PowerManager::class.java)
                wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "MaterialFiles:transfer").apply {
                    setReferenceCounted(false)
                    acquire()
                }
            } catch (_: Throwable) {}
        }
        refCount++
    }

    @Synchronized fun end() {
        if (refCount <= 0) return
        refCount--
        if (refCount == 0) {
            try { wakeLock?.let { if (it.isHeld) it.release() } } catch (_: Throwable) {}
            wakeLock = null
            try { wifiLock?.let { if (it.isHeld) it.release() } } catch (_: Throwable) {}
            wifiLock = null
        }
    }
}
