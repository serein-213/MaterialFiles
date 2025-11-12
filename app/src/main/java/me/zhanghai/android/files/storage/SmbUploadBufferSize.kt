/*
 * Copyright (c) 2025 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.storage

import androidx.annotation.StringRes
import me.zhanghai.android.files.R

enum class SmbUploadBufferSize(
    val bytes: Int,
    @StringRes val labelRes: Int
) {
    MIB_1(1 * 1024 * 1024, R.string.storage_edit_smb_server_upload_buffer_size_1_mib),
    MIB_4(4 * 1024 * 1024, R.string.storage_edit_smb_server_upload_buffer_size_4_mib),
    MIB_8(8 * 1024 * 1024, R.string.storage_edit_smb_server_upload_buffer_size_8_mib),
    MIB_12(12 * 1024 * 1024, R.string.storage_edit_smb_server_upload_buffer_size_12_mib);

    companion object {
        val DEFAULT: SmbUploadBufferSize = MIB_1

        fun fromBytes(bytes: Int): SmbUploadBufferSize =
            entries.firstOrNull { it.bytes == bytes } ?: DEFAULT
    }
}

