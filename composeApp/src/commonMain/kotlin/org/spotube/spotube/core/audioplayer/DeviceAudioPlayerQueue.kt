/*
 * Copyright (C) 2026 Kingkor Roy Tirtho and Spotube Contributors
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package org.spotube.spotube.core.audioplayer

import org.spotube.plugin_interfaces.plugin_apis.audio.StreamProtocol
import org.spotube.spotube.core.di.injectLogger
import org.spotube.spotube.core.network.InternetStateSource
import org.spotube.spotube.core.network.InternetState
import org.spotube.spotube.core.paths.Paths
import org.spotube.spotube.modules.blacklist.BlacklistRepository
import org.spotube.spotube.modules.downloads.DownloadedTrackSource
import org.spotube.spotube.modules.library.local_tracks.media.LocalMediaCacheRepository
import org.spotube.spotube.modules.plugin.PluginProvider
import org.spotube.spotube.modules.settings.SettingsProvider
import org.spotube.spotube.modules.settings.OfflineModePreference
import org.spotube.spotube.modules.settings.isOfflineModeActive
import org.spotube.spotube.modules.settings.downloadFolderPath
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.IO
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.mapNotNull
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import org.koin.core.component.KoinComponent
import org.koin.core.component.get
import kotlin.random.Random
import kotlin.time.Duration.Companion.milliseconds

class DeviceAudioPlayerQueue(
    private val audioPlayer: AudioPlayerInterface,
    private val settingsProvider: SettingsProvider,
    private val repository: QueueStateRepository,
    private val pluginProvider: PluginProvider,
    private val blacklistRepository: BlacklistRepository,
    private val paths: Paths,
    private val downloadedTrackRepository: DownloadedTrackSource,
    private val internetConnectivityRepository: InternetStateSource) : AudioPlayerQueue, KoinComponent {

    private val logger by injectLogger<DeviceAudioPlayerQueue>()

    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())

    private val entryByMediaUrl = MutableStateFlow<Map<String, QueueEntry>>(emptyMap())
    private val sourceQueueEntries = MutableStateFlow<List<QueueEntry>>(emptyList())
    private val failedLocalPlaybackPaths = MutableStateFlow<Set<String>>(emptySet())
    private val currentCollectionEntryState = MutableStateFlow<QueueCollectionEntry?>(null)
    private val collectionHistoryState = MutableStateFlow<List<QueueCollectionEntry>>(emptyList())

    private var isRestoringPersistedState = true

    // Eagerly: callers read `.value` (the stream proxy looks up the track it's asked to play,
    // Jam follows the room). With WhileSubscribed, `.value` went stale whenever nothing on
    // screen was collecting, so the proxy answered "not in the queue" (404) for new tracks.
    override val queueFlow: StateFlow<List<QueueEntry>> = combine(
        audioPlayer.playlistFlow,
        entryByMediaUrl) { playlist, knownEntries ->
        playlist.map { mediaItem ->
            knownEntries[mediaItem.url] ?: mediaItem.toFallbackQueueEntry()
        }
    }.stateIn(scope, SharingStarted.Eagerly, emptyList())

    override val currentQueueEntryFlow: StateFlow<QueueEntry?> = combine(
        audioPlayer.currentMediaItemFlow,
        entryByMediaUrl) { mediaItem, knownEntries ->
        mediaItem?.let { knownEntries[it.url] ?: it.toFallbackQueueEntry() }
    }.stateIn(scope, SharingStarted.Eagerly, null)

    override val currentCollectionEntryFlow: StateFlow<QueueCollectionEntry?> =
        currentCollectionEntryState.asStateFlow()

    override val collectionHistoryFlow: StateFlow<List<QueueCollectionEntry>> =
        collectionHistoryState.asStateFlow()

    init {
        logger.d { "Initializing DeviceAudioPlayerQueue" }
        scope.launch {
            logger.d { "Starting restoration of persisted queue state" }
            restorePersistedState()
            isRestoringPersistedState = false
            logger.d { "Persisted queue state restoration completed" }
        }

        scope.launch {
            audioPlayer.playlistFlow.collect {
                logger.d { "Playlist changed, persisting queue state" }
                persistQueueStateIfReady()
            }
        }

        scope.launch {
            audioPlayer.currentMediaItemFlow.collect {
                logger.d { "Current media item changed, persisting queue state" }
                persistQueueStateIfReady()
            }
        }

        scope.launch {
            audioPlayer.errorFlow.collect { error ->
                handlePlaybackError(error)
            }
        }

        scope.launch {
            combine(
                settingsProvider.settingsState,
                internetConnectivityRepository.state
            ) { settings, internet ->
                settings?.let { isOfflineModeActive(it.offlineMode, internet) }
            }
                .filterNotNull()
                .distinctUntilChanged()
                .collect { reloadQueueForAvailability() }
        }

        scope.launch {
            combine(
                audioPlayer.currentMediaItemFlow,
                audioPlayer.playlistFlow,
                audioPlayer.loopStateFlow) { currentMedia, playlist, loopState ->
                Triple(currentMedia, playlist, loopState)
            }.collect { (currentMedia, playlist, loopState) ->
                if (currentMedia == null || playlist.isEmpty()) return@collect
                if (loopState == LoopState.ALL) return@collect

                val currentIndex = playlist.indexOfFirst { it.url == currentMedia.url }
                if (currentIndex < 0) return@collect

                val tracksAfterCurrent = playlist.size - currentIndex - 1
                if (tracksAfterCurrent <= 0) {
                    handleQueueCompletion()
                }
            }
        }
    }

    override suspend fun load(
        entries: List<QueueEntry>,
        autoPlay: Boolean,
        startPosition: Int,
        collectionEntry: QueueCollectionEntry?) {
        logger.i { "Loading queue with ${entries.size} entries, autoPlay=$autoPlay, startPosition=$startPosition" }
        sourceQueueEntries.value = entries
        val indexedEntries = entries.mapIndexedNotNull { index, entry ->
            entry.toMediaItem()?.let { Triple(index, it, entry) }
        }
        val resolved = indexedEntries.map { it.second to it.third }
        val mediaItems = indexedEntries.map { it.second }
        if (mediaItems.isEmpty()) {
            logger.w { "load: no valid media items after filtering blanks" }
        }
        val normalizedStartPosition = if (mediaItems.isEmpty()) {
            0
        } else {
            indexedEntries.indexOfFirst { it.first >= startPosition }
                .takeIf { it >= 0 }
                ?: indexedEntries.lastIndex
        }
        logger.d { "Normalized start position: $startPosition -> $normalizedStartPosition" }
        entryByMediaUrl.value = entriesByUrl(resolved)
        updateCollectionContext(collectionEntry)
        audioPlayer.load(mediaItems, autoPlay, normalizedStartPosition)
        persistQueueStateIfReady()
        logger.i { "Queue loaded successfully" }
    }

    override suspend fun addToQueue(entry: QueueEntry) {
        val mediaItem = entry.toMediaItem() ?: run {
            logger.w { "addToQueue: skipping entry with blank url" }
            return
        }
        sourceQueueEntries.update { it + entry }
        logger.d { "Adding entry to queue: ${mediaItem.title}" }
        entryByMediaUrl.update { it + (mediaItem.url to entry) }
        audioPlayer.addMediaItem(mediaItem)
        persistQueueStateIfReady()
        logger.d { "Entry added successfully" }
    }

    override suspend fun addAllToQueue(entries: List<QueueEntry>, collectionEntry: QueueCollectionEntry?) {
        if (entries.isEmpty()) {
            logger.d { "addAllToQueue called with empty list, skipping" }
            return
        }

        logger.i { "Adding ${entries.size} entries to queue" }
        val resolved = entries.mapNotNull { entry ->
            entry.toMediaItem()?.let { it to entry }
        }
        if (resolved.isEmpty()) {
            logger.w { "addAllToQueue: all entries had blank urls, skipping" }
            return
        }
        val mediaItems = resolved.map { it.first }
        sourceQueueEntries.update { current -> current + resolved.map { it.second } }
        entryByMediaUrl.update {
            it + entriesByUrl(resolved)
        }

        updateCollectionContext(collectionEntry)

        mediaItems.forEach { mediaItem ->
            audioPlayer.addMediaItem(mediaItem)
        }

        persistQueueStateIfReady()
        logger.d { "All entries added successfully" }
    }

    override suspend fun addAllAfterCurrent(entries: List<QueueEntry>) {
        if (entries.isEmpty()) {
            logger.d { "addAllAfterCurrent called with empty list, skipping" }
            return
        }

        logger.i { "Adding ${entries.size} entries after current position" }
        val resolved = entries.mapNotNull { entry ->
            entry.toMediaItem()?.let { it to entry }
        }
        if (resolved.isEmpty()) {
            logger.w { "addAllAfterCurrent: all entries had blank urls, skipping" }
            return
        }
        val mediaItems = resolved.map { it.first }
        val currentEntry = getCurrentQueueEntry()
        val source = sourceQueueEntries.value
        val sourceIndex = source.indexOfFirst { it == currentEntry }
        sourceQueueEntries.value = if (sourceIndex >= 0) {
            source.toMutableList().apply { addAll(sourceIndex + 1, resolved.map { it.second }) }
        } else {
            source + resolved.map { it.second }
        }
        entryByMediaUrl.update {
            it + entriesByUrl(resolved)
        }

        mediaItems.forEach { mediaItem ->
            audioPlayer.insertMediaItemAtNextIndex(mediaItem)
        }

        persistQueueStateIfReady()
        logger.d { "All entries added after current successfully" }
    }

    override suspend fun removeFromQueue(entry: QueueEntry) {
        val mediaUrl = entry.toMediaItem()?.url ?: return
        removeFromQueueByMediaUrl(mediaUrl)
    }

    override suspend fun removeFromQueueByMediaUrl(mediaUrl: String) {
        val mediaItem = audioPlayer.playlistFlow.value.firstOrNull { it.url == mediaUrl }
        if (mediaItem == null) {
            logger.w { "Attempted to remove non-existent media item: $mediaUrl" }
            return
        }
        logger.d { "Removing media item from queue: ${mediaItem.title}" }
        val removedEntry = entryByMediaUrl.value[mediaUrl]
        audioPlayer.removeMediaItem(mediaItem)
        entryByMediaUrl.update { it - mediaUrl }
        if (removedEntry != null) {
            sourceQueueEntries.update { entries ->
                val index = entries.indexOf(removedEntry)
                if (index < 0) entries else entries.toMutableList().apply { removeAt(index) }
            }
        }
        persistQueueStateIfReady()
        logger.d { "Media item removed successfully" }
    }

    override suspend fun move(fromIndex: Int, toIndex: Int) {
        logger.d { "Moving queue item from index $fromIndex to $toIndex" }
        val visibleEntries = getQueue()
        audioPlayer.moveMediaItem(fromIndex, toIndex)
        reorderSourceEntries(visibleEntries, fromIndex, toIndex)
        persistQueueStateIfReady()
        logger.d { "Queue item moved successfully" }
    }

    override suspend fun jumpTo(index: Int, autoPlay: Boolean) {
        val queueSize = audioPlayer.playlistFlow.value.size
        if (queueSize == 0) {
            logger.w { "jumpTo called with empty queue" }
            return
        }

        val normalizedIndex = index.coerceIn(0, queueSize - 1)
        logger.d { "Jumping to queue index $index (normalized: $normalizedIndex), autoPlay=$autoPlay" }
        audioPlayer.jumpTo(normalizedIndex)
        if (autoPlay) {
            audioPlayer.play()
        }
        persistQueueStateIfReady()
    }

    override suspend fun reloadCurrent() {
        val current = currentQueueEntryFlow.value ?: run {
            logger.w { "reloadCurrent called with no current entry" }
            return
        }
        val queue = queueFlow.value

        // Using separate current index entry as the current track's source url has changed so it won't match
        val index = queue.indexOfFirst { entry ->
            when (entry) {
                is QueueEntry.StreamingTrack if current is QueueEntry.StreamingTrack ->
                    entry.track.id == current.track.id

                is QueueEntry.LocalTrack if current is QueueEntry.LocalTrack ->
                    entry.url == current.url && entry.name == current.name

                else -> false
            }
        }
        if (index < 0) {
            logger.w { "reloadCurrent: current entry not found in queue" }
            return
        }
        logger.i { "Reloading current track at queue index $index" }
        jumpTo(index, autoPlay = true)
    }

    override suspend fun clear() {
        logger.i { "Clearing queue and collection history" }
        sourceQueueEntries.value = emptyList()
        entryByMediaUrl.value = emptyMap()
        currentCollectionEntryState.value = null
        collectionHistoryState.value = emptyList()
        audioPlayer.load(emptyList(), autoPlay = false, startPosition = 0)
        repository.clearState()
        logger.i { "Queue cleared successfully" }
    }

    override suspend fun getQueue(): List<QueueEntry> {
        val knownEntries = entryByMediaUrl.value
        return audioPlayer.playlistFlow.value.map { mediaItem ->
            knownEntries[mediaItem.url] ?: mediaItem.toFallbackQueueEntry()
        }
    }

    override suspend fun getCurrentQueueEntry(): QueueEntry? {
        val mediaItem = audioPlayer.currentMediaItemFlow.value ?: return null
        return entryByMediaUrl.value[mediaItem.url] ?: mediaItem.toFallbackQueueEntry()
    }

    override suspend fun getCurrentCollectionEntry(): QueueCollectionEntry? {
        return currentCollectionEntryState.value
    }

    override suspend fun getCollectionHistory(): List<QueueCollectionEntry> {
        return collectionHistoryState.value
    }

    private var isFetchingRecommendations = false
    private var endlessPlaybackSuppressed = false

    override fun setEndlessPlaybackSuppressed(suppressed: Boolean) {
        endlessPlaybackSuppressed = suppressed
    }

    private suspend fun handleQueueCompletion() {
        if (isFetchingRecommendations || endlessPlaybackSuppressed) return

        val settings = settingsProvider.settingsState.value ?: return
        if (!settings.enableEndlessPlayback) return

        val queue = queueFlow.value
        val streamingTracks = queue.filterIsInstance<QueueEntry.StreamingTrack>()
        if (streamingTracks.isEmpty()) return

        val seedTracks = if (streamingTracks.size <= 5) {
            streamingTracks
        } else {
            val shuffled = streamingTracks.shuffled(Random)
            shuffled.take(5)
        }

        val seedTrackIds = seedTracks.map { it.track.id }
        if (seedTrackIds.isEmpty()) return

        isFetchingRecommendations = true
        logger.i { "Endless playback: fetching recommendations with ${seedTrackIds.size} seed tracks" }

        val metadataService = pluginProvider.selectedMetadataPlugin.value ?: run {
            logger.w { "Endless playback: no metadata plugin available" }
            isFetchingRecommendations = false
            return
        }

        try {
            val recommendations = metadataService.use {
                metadataTrackAPI.recommendationsBasedOnTracks(seedTrackIds, limit = 20)
            }

            if (recommendations.isEmpty()) {
                logger.w { "Endless playback: no recommendations returned" }
                isFetchingRecommendations = false
                return
            }

            val blacklistedTrackIds = blacklistRepository.blacklistedTracks.first().map { it.id }.toSet()
            val blacklistedArtistIds = blacklistRepository.blacklistedArtists.first().map { it.id }.toSet()

            val filteredRecommendations = recommendations.filter { track ->
                val trackBlacklisted = track.id in blacklistedTrackIds
                val artistBlacklisted = track.artists.any { it.id in blacklistedArtistIds }
                !trackBlacklisted && !artistBlacklisted
            }

            if (filteredRecommendations.isEmpty()) {
                logger.w { "Endless playback: all recommendations were blacklisted" }
                isFetchingRecommendations = false
                return
            }

            val newEntries = filteredRecommendations.map { track ->
                QueueEntry.StreamingTrack(track = track, url = "")
            }

            logger.i { "Endless playback: adding ${newEntries.size} recommended tracks to queue" }
            addAllToQueue(newEntries)
        } catch (e: Exception) {
            logger.e(e) { "Endless playback: failed to fetch recommendations" }
        } finally {
            isFetchingRecommendations = false
        }
    }

    private suspend fun restorePersistedState() {
        val state = repository.getPersistedState()
        if (state == null) {
            logger.d { "No persisted state found" }
            return
        }

        logger.i { "Restoring persisted state with ${state.entries.size} entries, currentIndex=${state.currentIndex}" }
        currentCollectionEntryState.value = state.currentCollectionEntry
        collectionHistoryState.value = state.collectionHistory.ifEmpty {
            state.currentCollectionEntry?.let(::listOf) ?: emptyList()
        }

        if (state.entries.isEmpty()) {
            logger.d { "Persisted state has no entries" }
            return
        }

        sourceQueueEntries.value = state.entries
        val entriesWithCovers = withLocalCovers(state.entries)
        val indexedEntries = entriesWithCovers.mapIndexedNotNull { index, entry ->
            entry.toMediaItem()?.let { Triple(index, it, entry) }
        }
        if (indexedEntries.isEmpty()) {
            logger.w { "restorePersistedState: all entries had blank urls" }
            return
        }
        val restored = indexedEntries.map { it.second to it.third }
        val mediaItems = indexedEntries.map { it.second }
        entryByMediaUrl.value = entriesByUrl(restored)
        val normalizedStartPosition = indexedEntries.indexOfFirst { it.first >= state.currentIndex }
            .takeIf { it >= 0 }
            ?: indexedEntries.lastIndex
        logger.d { "Loading restored playlist with normalized start position: ${state.currentIndex} -> $normalizedStartPosition" }
        audioPlayer.load(mediaItems, autoPlay = false, startPosition = normalizedStartPosition)
        logger.i { "Persisted state restored successfully" }
    }

    private suspend fun reloadQueueForAvailability(forceAutoPlay: Boolean = false) {
        if (isRestoringPersistedState) return
        val entries = sourceQueueEntries.value
        if (entries.isEmpty()) return

        val currentEntry = getCurrentQueueEntry()
        val currentSourceIndex = currentEntry?.let(entries::indexOf)?.takeIf { it >= 0 } ?: 0
        val currentPosition = audioPlayer.positionFlow.value
        val shouldResume = forceAutoPlay ||
            audioPlayer.playerStateFlow.value in setOf(PlayerState.PLAYING, PlayerState.BUFFERING)
        val indexedEntries = entries.mapIndexedNotNull { index, entry ->
            entry.toMediaItem()?.let { Triple(index, it, entry) }
        }
        val resolved = indexedEntries.map { it.second to it.third }
        val mediaItems = indexedEntries.map { it.second }
        entryByMediaUrl.value = entriesByUrl(resolved)

        if (indexedEntries.isEmpty()) {
            audioPlayer.load(emptyList(), autoPlay = false, startPosition = 0)
            persistQueueStateIfReady()
            return
        }

        val targetResolvedIndex = indexedEntries.indexOfFirst { it.first >= currentSourceIndex }
            .takeIf { it >= 0 }
            ?: 0
        val targetSourceIndex = indexedEntries[targetResolvedIndex].first
        audioPlayer.load(mediaItems, autoPlay = shouldResume, startPosition = targetResolvedIndex)
        if (targetSourceIndex == currentSourceIndex && currentPosition > kotlin.time.Duration.ZERO) {
            audioPlayer.seekTo(currentPosition)
        }
        persistQueueStateIfReady()
    }

    private suspend fun handlePlaybackError(error: Throwable) {
        val mediaItem = audioPlayer.currentMediaItemFlow.value ?: return
        val entry = entryByMediaUrl.value[mediaItem.url] as? QueueEntry.StreamingTrack ?: return
        val settings = settingsProvider.settingsState.mapNotNull { it }.first()
        val isOffline = isOfflineModeActive(settings.offlineMode, internetConnectivityRepository.state.value)
        if (isOffline) return

        val localPath = downloadedTrackRepository.findDownloadedPath(
            entry.track,
            settings.downloadFolderPath(paths)
        ) ?: return
        if (mediaItem.url != localPath || localPath in failedLocalPlaybackPaths.value) return
        failedLocalPlaybackPaths.update { it + localPath }

        logger.w(error) {
            "Downloaded audio failed for track ${entry.track.id}; retrying with streaming source"
        }
        reloadQueueForAvailability(forceAutoPlay = true)
    }

    /** First entry wins for a repeated url, as before. */
    private fun entriesByUrl(resolved: List<Pair<MediaItem, QueueEntry>>): Map<String, QueueEntry> = buildMap {
        resolved.forEach { (item, entry) -> if (item.url !in this) put(item.url, entry) }
    }

    private fun reorderSourceEntries(visibleEntries: List<QueueEntry>, fromIndex: Int, toIndex: Int) {
        val source = sourceQueueEntries.value.toMutableList()
        if (fromIndex !in visibleEntries.indices || toIndex !in visibleEntries.indices) {
            sourceQueueEntries.value = visibleEntries
            return
        }

        var sourceCursor = 0
        val sourceIndices = mutableListOf<Int>()
        for (entry in visibleEntries) {
            val index = (sourceCursor until source.size).firstOrNull { source[it] == entry } ?: run {
                sourceQueueEntries.value = visibleEntries
                return
            }
            sourceCursor = index + 1
            sourceIndices += index
        }
        val sourceFrom = sourceIndices[fromIndex]
        val sourceTo = sourceIndices[toIndex]
        val movedEntry = source.removeAt(sourceFrom)
        source.add(sourceTo.coerceIn(0, source.size), movedEntry)
        sourceQueueEntries.value = source
    }

    /** Local covers aren't persisted with the queue; look them up in the local media index. */
    private suspend fun withLocalCovers(entries: List<QueueEntry>): List<QueueEntry> {
        if (entries.none { it is QueueEntry.LocalTrack }) return entries
        val covers = runCatching {
            get<LocalMediaCacheRepository>().cacheFlow.first().folders
                .flatMap { it.tracks }
                .mapNotNull { track -> track.coverBytes?.let { track.path to it } }
                .toMap()
        }.getOrElse {
            logger.w(it) { "Couldn't read local media index for queue covers" }
            emptyMap()
        }
        if (covers.isEmpty()) return entries
        return entries.map { entry ->
            if (entry is QueueEntry.LocalTrack && entry.coverBytes == null) {
                covers[entry.url]?.let { entry.copy(coverBytes = it) } ?: entry
            } else entry
        }
    }

    /**
     * Runs from fire-and-forget collectors on a scope without an exception handler, where a
     * failed write (disk full, I/O error) would otherwise crash the app. Losing one save is fine.
     */
    private suspend fun persistQueueStateIfReady() {
        try {
            persistQueueState()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.e(e) { "Failed to persist queue state" }
        }
    }

    private suspend fun persistQueueState() {
        if (isRestoringPersistedState) {
            logger.v { "Skipping persist: still restoring persisted state" }
            return
        }

        val queueEntries = sourceQueueEntries.value.ifEmpty { getQueue() }
        if (queueEntries.isEmpty()) {
            logger.d { "Persisting queue state: clearing state (queue is empty)" }
            repository.clearState()
            return
        }

        val playlist = audioPlayer.playlistFlow.value
        val currentMedia = audioPlayer.currentMediaItemFlow.value
        val currentEntry = currentMedia?.let { current ->
            entryByMediaUrl.value[current.url]
        }
        val currentIndex = currentEntry?.let(queueEntries::indexOf)?.takeIf { it >= 0 }
            ?: currentMedia?.let { current ->
                playlist.indexOfFirst { it.url == current.url }.takeIf { it >= 0 }
            }
            ?: 0
        val normalizedCurrentIndex = currentIndex.coerceIn(0, queueEntries.lastIndex)

        logger.d { "Persisting queue state: ${queueEntries.size} entries, currentIndex=$currentIndex (normalized: $normalizedCurrentIndex)" }
        repository.saveState(
            PersistedQueueState(
                entries = queueEntries,
                currentIndex = normalizedCurrentIndex,
                currentCollectionEntry = currentCollectionEntryState.value,
                collectionHistory = collectionHistoryState.value)
        )
    }

    private fun updateCollectionContext(collectionEntry: QueueCollectionEntry?) {
        if (collectionEntry != null) {
            logger.d { "Updating collection context: ${collectionEntry.id}" }
        } else {
            logger.d { "Clearing collection context" }
        }

        currentCollectionEntryState.value = collectionEntry

        if (collectionEntry == null) return

        collectionHistoryState.update { history ->
            val updated = listOf(collectionEntry) + history.filterNot { it == collectionEntry }
            logger.v { "Collection history updated, size now: ${updated.size}" }
            updated
        }
    }

    private suspend fun QueueEntry.toMediaItem(): MediaItem? {
        return when (this) {
            is QueueEntry.StreamingTrack -> {
                val settings = settingsProvider.settingsState.mapNotNull { it }.first()
                val localPath = downloadedTrackRepository.findDownloadedPath(
                    track,
                    settings.downloadFolderPath(paths))
                val isOffline = settings.offlineMode == OfflineModePreference.Offline ||
                    internetConnectivityRepository.state.value == InternetState.Unavailable
                val usableLocalPath = localPath?.takeUnless { it in failedLocalPlaybackPaths.value }
                val streamingUrl = if (isOffline) {
                    logger.i { "Skipping ${track.id} in offline mode because it has no local download" }
                    null
                } else {
                    url.ifBlank { buildStreamingUrl(track.id, protocol) }
                }
                val resolvedUrl = resolveTrackPlaybackUrl(usableLocalPath, isOffline, streamingUrl) ?: return null
                if (resolvedUrl.isBlank()) return null
                MediaItem(
                    title = track.title,
                    artist = track.artists.joinToString(", ") { artist -> artist.name },
                    album = track.album?.title.orEmpty(),
                    duration = track.durationMs.milliseconds,
                    coverURL = artworkUrl.orEmpty(),
                    url = resolvedUrl,
                    protocol = protocol)
            }

            is QueueEntry.LocalTrack -> {
                if (url.isBlank()) return null
                MediaItem(
                    title = name,
                    artist = artists.joinToString(", "),
                    album = album.orEmpty(),
                    duration = duration.milliseconds,
                    coverURL = "",
                    url = url,
                    coverBytes = coverBytes?.takeIf { it.isNotEmpty() })
            }
        }

    }

    private fun MediaItem.toFallbackQueueEntry(): QueueEntry {
        return QueueEntry.LocalTrack(
            name = title,
            artists = artist.split(',').map { it.trim() }.filter { it.isNotEmpty() },
            duration = duration.inWholeMilliseconds,
            album = album.ifBlank { null },
            coverBytes = null,
            url = url)
    }

    private suspend fun buildStreamingUrl(trackId: String, protocol: StreamProtocol): String {
        val port: Int =
            settingsProvider.settingsState.mapNotNull { it?.playbackProxyServerPort }.first()
        val baseUrl = "http://127.0.0.1:$port"
        return when (protocol) {
            StreamProtocol.HLS, StreamProtocol.DASH -> "${baseUrl.trimEnd('/')}/manifest/$trackId"
            StreamProtocol.PROGRESSIVE -> "${baseUrl.trimEnd('/')}/stream/$trackId"
        }
    }

}

internal fun resolveTrackPlaybackUrl(
    localPath: String?,
    isOffline: Boolean,
    streamingUrl: String?
): String? = localPath ?: if (isOffline) null else streamingUrl
