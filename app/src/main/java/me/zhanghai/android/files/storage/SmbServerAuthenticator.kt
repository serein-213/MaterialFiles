/*
 * Copyright (c) 2020 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.storage

import me.zhanghai.android.files.provider.smb.client.Authenticator
import me.zhanghai.android.files.provider.smb.client.Authority
import me.zhanghai.android.files.settings.Settings
import me.zhanghai.android.files.util.valueCompat

object SmbServerAuthenticator : Authenticator {
    private val transientServers = mutableSetOf<SmbServer>()

    override fun getPassword(authority: Authority): String? =
        findServer(authority)?.password

    override fun getReadaheadBufferSize(authority: Authority): Int =
        findServer(authority)?.readaheadBufferSize?.bytes ?: SmbReadaheadBufferSize.DEFAULT.bytes

    override fun getUploadBufferSize(authority: Authority): Int =
        findServer(authority)?.uploadBufferSize?.bytes ?: SmbUploadBufferSize.DEFAULT.bytes

    fun addTransientServer(server: SmbServer) {
        synchronized(transientServers) { transientServers += server }
    }

    fun removeTransientServer(server: SmbServer) {
        synchronized(transientServers) { transientServers -= server }
    }

    fun getReadaheadBufferSizeOrDefault(authority: Authority): Int =
        getReadaheadBufferSize(authority)

    fun getUploadBufferSizeOrDefault(authority: Authority): Int =
        getUploadBufferSize(authority)

    private fun findServer(authority: Authority): SmbServer? =
        synchronized(transientServers) { transientServers.find { it.authority == authority } }
            ?: Settings.STORAGES.valueCompat.find {
                it is SmbServer && it.authority == authority
            } as SmbServer?
}
