/*
 * Copyright (c) 2020 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.smb.client

interface Authenticator {
    fun getPassword(authority: Authority): String?

    fun getReadaheadBufferSize(authority: Authority): Int

    fun getUploadBufferSize(authority: Authority): Int
}
