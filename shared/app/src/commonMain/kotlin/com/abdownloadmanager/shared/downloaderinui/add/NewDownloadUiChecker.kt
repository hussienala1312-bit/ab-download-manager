package com.abdownloadmanager.shared.downloaderinui.add

import arrow.core.identity
import com.abdownloadmanager.shared.downloaderinui.DownloadSize
import com.abdownloadmanager.shared.downloaderinui.LinkChecker
import com.abdownloadmanager.shared.downloaderinui.LinkCheckerFactory
import com.abdownloadmanager.shared.util.DownloadSystem
import ir.amirab.downloader.connection.IResponseInfo
import ir.amirab.downloader.downloaditem.IDownloadCredentials
import ir.amirab.util.flow.onEachLatest
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.debounce
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.flow.update
import kotlin.time.Duration.Companion.milliseconds

abstract class NewDownloadUiChecker<
        TCredentials : IDownloadCredentials,
        TResponseInfoType : IResponseInfo,
        TDownloadSize : DownloadSize,
        TLinkChecker : LinkChecker<TCredentials, TResponseInfoType, TDownloadSize>,
        >(
    initialCredentials: TCredentials,
    linkCheckerFactory: LinkCheckerFactory<TCredentials, TResponseInfoType, TDownloadSize, TLinkChecker>,
    initialFolder: String,
    initialName: String = "",
    downloadSystem: DownloadSystem,
    scope: CoroutineScope,
) {
    val credentials = MutableStateFlow(initialCredentials)
    val name = MutableStateFlow(initialName)
    val folder = MutableStateFlow(initialFolder)

    protected val linkChecker = linkCheckerFactory.createLinkChecker(credentials.value)
    protected val newDownloadChecker = NewDownloadChecker(
        linkChecker = linkChecker,
        initialName = name.value,
        initialFolder = folder.value,
        downloadSystem = downloadSystem,
        parentScope = scope,
    )
    val downloadSize: StateFlow<TDownloadSize?> = linkChecker.downloadSize

    val gettingResponseInfo = linkChecker.isLoading
    val responseResult = linkChecker.responseResult
    val responseInfo = linkChecker.responseInfo
    val lastErrorReason = responseResult.map { result ->
        result
            ?.fold(
                onSuccess = { it.unsuccessFullException },
                onFailure = ::identity
            )
            ?.let(downloadSystem.errorMapperRegistry::getReason)

    }.stateIn(scope, started = SharingStarted.Eagerly, null)

    val canAddToDownloadResult = newDownloadChecker.canAddResult
    val canAdd = newDownloadChecker.canAdd
    val isDuplicate = newDownloadChecker.isDuplicate

    private val refreshResponseInfoImmediately = MutableSharedFlow<Unit>(
        replay = 1,
        onBufferOverflow = BufferOverflow.DROP_LATEST
    )
    private val scheduleRefreshResponseInfo = MutableSharedFlow<Unit>(
        replay = 1,
        onBufferOverflow = BufferOverflow.DROP_LATEST
    )
    private val scheduleRecheckAddToDownloadIsPossible = MutableSharedFlow<Unit>(
        replay = 1,
        onBufferOverflow = BufferOverflow.DROP_LATEST
    )

    fun refresh() {
        refreshResponseInfoImmediately.tryEmit(Unit)
    }

    private fun scheduleRefresh(
        alsoRecheckLink: Boolean
    ) {
        if (alsoRecheckLink) {
            scheduleRefreshResponseInfo.tryEmit(Unit)
        }
        scheduleRecheckAddToDownloadIsPossible.tryEmit(Unit)
    }

    init {
        merge(
            scheduleRefreshResponseInfo.debounce(500.milliseconds),
            refreshResponseInfoImmediately
        ).onEachLatest {
            linkChecker.check()
        }.launchIn(scope)
        merge(
            scheduleRecheckAddToDownloadIsPossible,
//            ...
        ).onEachLatest {
            newDownloadChecker.check()
        }.launchIn(scope)



        linkChecker.suggestedName
            .onEach {
                it?.let { name ->
                    val media = setOf(
                        "jpg", "jpeg", "png", "gif", "webp", "avif", "bmp", "svg",
                        "mp4", "mkv", "webm", "mov", "avi", "m4v", "ts"
                    )
                    // what the server says the file is, e.g. image/jpeg
                    val info = linkChecker.responseInfo.value
                            as? ir.amirab.downloader.connection.response.HttpResponseInfo
                    val type = info?.responseHeaders?.get("content-type").orEmpty()
                        .substringBefore(';').trim().lowercase()
                    val typeExt =
                        if (type.startsWith("image/") || type.startsWith("video/")) {
                            when (val sub = type.substringAfter('/')) {
                                "jpeg" -> "jpg"
                                "svg+xml" -> "svg"
                                "quicktime" -> "mov"
                                "x-matroska" -> "mkv"
                                "mp2t" -> "ts"
                                else -> sub
                            }
                        } else ""
                    val ext = listOf(name.substringAfterLast('.', "").lowercase(), typeExt)
                        .firstOrNull { e -> e in media }

                    val newName = if (initialName.isBlank() || ext == null) {
                        // apps, zips and everything else: use the server's name
                        name
                    } else {
                        // images and videos: website name plus the right ending
                        val oldExt = initialName.substringAfterLast('.', "").lowercase()
                        val base =
                            if (oldExt in media) initialName.substringBeforeLast('.')
                            else initialName
                        "$base.$ext"
                    }
                    this.name.update { newName }
                }
            }.launchIn(scope)


        credentials.onEach { credentials ->
            linkChecker.credentials.update { credentials }
            scheduleRefresh(alsoRecheckLink = true)
        }.launchIn(scope)
        name.onEach { name ->
            if (newDownloadChecker.name.value != name) {
                newDownloadChecker.name.update { name }
                scheduleRefresh(alsoRecheckLink = false)
            }
        }.launchIn(scope)
        folder.onEach { folder ->
            if (newDownloadChecker.folder.value != folder) {
                newDownloadChecker.folder.update { folder }
                scheduleRefresh(alsoRecheckLink = false)
            }
        }.launchIn(scope)
    }
}
