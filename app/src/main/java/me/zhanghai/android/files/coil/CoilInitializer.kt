/*
 * Copyright (c) 2020 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.coil

import android.os.Build
import coil.Coil
import coil.ImageLoader
import coil.decode.GifDecoder
import coil.decode.ImageDecoderDecoder
import coil.decode.SvgDecoder
import coil.memory.MemoryCache
import kotlinx.coroutines.Dispatchers
import me.zhanghai.android.files.app.application

fun initializeCoil() {
    Coil.setImageLoader(
        ImageLoader.Builder(application)
            // Prefer RGB_565 when possible to reduce heap usage for large bitmaps.
            .allowRgb565(true)
            // Limit parallelism to lower peak memory when many thumbnails/images load at once.
            .bitmapFactoryMaxParallelism(2)
            .fetcherDispatcher(Dispatchers.IO.limitedParallelism(3))
            .decoderDispatcher(Dispatchers.IO.limitedParallelism(2))
            .transformationDispatcher(Dispatchers.Default.limitedParallelism(2))
            // Trim memory cache to avoid piling up many large bitmaps when browsing folders.
            .memoryCache {
                MemoryCache.Builder(application)
                    // Default is ~25%; use 12% to be safer on low-memory devices.
                    .maxSizePercent(0.12)
                    // Prefer weak references so GC can reclaim bitmaps aggressively under pressure.
                    .strongReferencesEnabled(false)
                    .weakReferencesEnabled(true)
                    .build()
            }
            .components {
                add(AppIconApplicationInfoKeyer())
                add(AppIconApplicationInfoFetcherFactory(application))
                add(AppIconPackageNameKeyer())
                add(AppIconPackageNameFetcherFactory(application))
                add(PathAttributesKeyer())
                add(PathAttributesFetcher.Factory(application))
                add(
                    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                        ImageDecoderDecoder.Factory()
                    } else {
                        GifDecoder.Factory()
                    }
                )
                add(SvgDecoder.Factory(false))
            }
            .build()
    )
}
