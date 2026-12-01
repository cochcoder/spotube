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

package org.spotube.spotube.modules.downloads

import androidx.datastore.preferences.core.edit
import org.spotube.plugin_interfaces.plugin_apis.metadata.track.MetadataTrack
import org.spotube.spotube.core.db.Database
import org.spotube.spotube.core.db.DatabaseKeys
import org.spotube.spotube.core.paths.Paths
import org.spotube.spotube.modules.library.local_tracks.media.LocalMediaLibraryCoordinator
import org.spotube.spotube.modules.library.local_tracks.media.LocalMediaTrack
import org.spotube.spotube.modules.settings.SettingsRepository
import org.spotube.spotube.modules.settings.downloadFolderPath
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.Json
import okio.FileSystem
import okio.Path.Companion.toPath
import okio.buffer

fun interface DownloadedTrackSource {
    suspend fun findDownloadedPath(track: MetadataTrack, downloadFolder: String): String?
}

class DownloadedTrackRepository(
    private val database: Database,
    private val localMediaLibraryCoordinator: LocalMediaLibraryCoordinator,
    private val settingsRepository: SettingsRepository,
    private val paths: Paths
) : DownloadedTrackSource {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val mutex = Mutex()
    private val json = Json { ignoreUnknownKeys = true }

    val downloadedTrackPaths: StateFlow<Map<String, String>> =
        database.downloadedTracksDataStore.data
            .map { preferences ->
                preferences[DatabaseKeys.DOWNLOADED_TRACK_PATHS_KEY]?.let { raw ->
                    runCatching { json.decodeFromString<Map<String, String>>(raw) }.getOrDefault(emptyMap())
                } ?: emptyMap()
            }
            .stateIn(scope, SharingStarted.Eagerly, emptyMap())

    val downloadedTrackIds: StateFlow<Set<String>> = combine(
        downloadedTrackPaths,
        localMediaLibraryCoordinator.cacheState
    ) { paths, _ ->
        paths.filterValues(::fileExists).keys
    }
        .stateIn(scope, SharingStarted.Eagerly, emptySet())

    val localMediaRevision: StateFlow<Long> = localMediaLibraryCoordinator.cacheState
        .map { it.indexedAtEpochMs }
        .stateIn(scope, SharingStarted.Eagerly, 0L)

    private val legacyDownloadsByMetadata = combine(
        localMediaLibraryCoordinator.cacheState,
        settingsRepository.userSettings
    ) { cache, settings ->
        val folder = settings.downloadFolderPath(paths)
        cache.folders.asSequence()
            .flatMap { it.tracks.asSequence() }
            .filter { localTrack ->
                val filePath = localTrack.browserPath ?: localTrack.path
                isInFolder(filePath, folder) && fileExists(filePath) &&
                    localTrack.durationMs > 0L && localTrack.artists.isNotEmpty()
            }
            .groupBy(
                keySelector = { localTrack -> legacyMetadataKey(localTrack.name, localTrack.artists) },
                valueTransform = { localTrack -> localTrack.durationMs })
    }
        .flowOn(Dispatchers.IO)
        .stateIn(scope, SharingStarted.Eagerly, emptyMap())

    suspend fun recordDownload(trackId: String, path: String) {
        if (trackId.isBlank()) return
        require(path.isNotBlank())
        mutex.withLock {
            database.downloadedTracksDataStore.edit { preferences ->
                val paths = preferences[DatabaseKeys.DOWNLOADED_TRACK_PATHS_KEY]
                    ?.let { runCatching { json.decodeFromString<Map<String, String>>(it) }.getOrDefault(emptyMap()) }
                    .orEmpty()
                preferences[DatabaseKeys.DOWNLOADED_TRACK_PATHS_KEY] =
                    json.encodeToString(paths + (trackId to path))
            }
        }
    }

    override suspend fun findDownloadedPath(track: MetadataTrack, downloadFolder: String): String? {
        val savedPath = downloadedTrackPaths.value[track.id]
        if (savedPath != null) {
            if (fileExists(savedPath)) return savedPath
            removeDownload(track.id, savedPath)
        }

        val matches = findLegacyMatches(track, downloadFolder)

        if (matches.size != 1) return null
        val match = matches.single()
        val filePath = match.browserPath ?: match.path
        if (!fileExists(filePath)) return null
        recordDownload(track.id, filePath)
        return filePath
    }

    fun hasDownloadedCopy(track: MetadataTrack): Boolean {
        val key = legacyMetadataKey(track.title, track.artists.map { it.name })
        return hasUniqueDurationMatch(track.durationMs, legacyDownloadsByMetadata.value[key].orEmpty())
    }

    private fun findLegacyMatches(track: MetadataTrack, downloadFolder: String): List<LocalMediaTrack> =
        localMediaLibraryCoordinator.cacheState.value.folders
            .asSequence()
            .flatMap { it.tracks.asSequence() }
            .filter { localTrack ->
                val filePath = localTrack.browserPath ?: localTrack.path
                isInFolder(filePath, downloadFolder) && matchesMetadata(track, localTrack)
            }
            .distinctBy { it.path }
            .toList()

    private suspend fun removeDownload(trackId: String, expectedPath: String) {
        mutex.withLock {
            database.downloadedTracksDataStore.edit { preferences ->
                val paths = preferences[DatabaseKeys.DOWNLOADED_TRACK_PATHS_KEY]
                    ?.let { runCatching { json.decodeFromString<Map<String, String>>(it) }.getOrDefault(emptyMap()) }
                    .orEmpty()
                if (paths[trackId] == expectedPath) {
                    preferences[DatabaseKeys.DOWNLOADED_TRACK_PATHS_KEY] =
                        json.encodeToString(paths - trackId)
                }
            }
        }
    }

    private fun fileExists(path: String): Boolean = runCatching {
        val filePath = path.toPath(normalize = true)
        val metadata = FileSystem.SYSTEM.metadataOrNull(filePath)
        if (metadata == null || !metadata.isRegularFile || metadata.size == 0L) {
            return@runCatching false
        }
        FileSystem.SYSTEM.source(filePath).buffer().use { it.readByte() }
        true
    }.getOrDefault(false)
}

internal fun matchesMetadata(track: MetadataTrack, localTrack: LocalMediaTrack): Boolean {
    if (normalizeTrackText(track.title) != normalizeTrackText(localTrack.name)) return false

    val expectedArtists = track.artists.map { normalizeTrackText(it.name) }
    val localArtists = localTrack.artists.map(::normalizeTrackText)
    if (expectedArtists != localArtists || expectedArtists.isEmpty()) return false

    return track.durationMs > 0L && localTrack.durationMs > 0L &&
        kotlin.math.abs(track.durationMs - localTrack.durationMs) <= 2_000L
}

internal fun hasUniqueDurationMatch(trackDurationMs: Long, durations: List<Long>): Boolean =
    trackDurationMs > 0L && durations.count { kotlin.math.abs(trackDurationMs - it) <= 2_000L } == 1

private fun normalizeTrackText(value: String): String =
    value.trim().lowercase().replace(Regex("\\s+"), " ")

private fun legacyMetadataKey(title: String, artists: List<String>): String =
    normalizeTrackText(title) + "\u0000" + artists.joinToString("\u0000", transform = ::normalizeTrackText)

private fun isInFolder(path: String, folder: String): Boolean {
    val normalizedPath = path.replace('\\', '/').trimEnd('/')
    val normalizedFolder = folder.replace('\\', '/').trimEnd('/')
    return normalizedPath.startsWith("$normalizedFolder/")
}
