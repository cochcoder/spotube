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

import org.spotube.plugin_interfaces.plugin_apis.metadata.artist.MetadataArtist
import org.spotube.plugin_interfaces.plugin_apis.metadata.track.MetadataTrack
import org.spotube.spotube.core.audioplayer.resolveTrackPlaybackUrl
import org.spotube.spotube.core.network.InternetState
import org.spotube.spotube.modules.library.local_tracks.media.LocalMediaTrack
import org.spotube.spotube.modules.settings.OfflineModePreference
import org.spotube.spotube.modules.settings.isOfflineModeActive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class OfflinePlaybackBehaviorTest {
    private val artist = MetadataArtist.Basic(
        id = "artist-1",
        name = "Artist",
        thumbnails = emptyList(),
        externalUri = null)

    private val track = MetadataTrack(
        id = "track-1",
        title = "Song",
        durationMs = 180_000,
        trackNumber = 1,
        discNumber = 1,
        artists = listOf(artist),
        album = null,
        thumbnails = null,
        explicit = false,
        popularity = null,
        isrcCode = null,
        externalUri = null)

    @Test
    fun downloadedTrackMatchRequiresTitleArtistAndDuration() {
        val local = LocalMediaTrack(
            path = "/Music/Artist - Song.mp3",
            name = "Song",
            artists = listOf("Artist"),
            durationMs = 180_000)

        assertTrue(matchesMetadata(track, local))
        assertFalse(matchesMetadata(track, local.copy(artists = listOf("Another Artist"))))
        assertFalse(matchesMetadata(track, local.copy(durationMs = 170_000)))
        assertFalse(matchesMetadata(track, local.copy(name = "Song (live)")))
    }

    @Test
    fun legacyDownloadIsAvailableOnlyWhenDurationMatchIsUnique() {
        assertTrue(hasUniqueDurationMatch(track.durationMs, listOf(180_500L)))
        assertFalse(hasUniqueDurationMatch(track.durationMs, listOf(180_500L, 179_500L)))
        assertFalse(hasUniqueDurationMatch(track.durationMs, listOf(170_000L)))
        assertFalse(hasUniqueDurationMatch(0L, listOf(1_000L)))
    }

    @Test
    fun prefersLocalFilesAndOnlyStreamsWhenOnline() {
        assertEquals(
            "/Music/song.mp3",
            resolveTrackPlaybackUrl("/Music/song.mp3", isOffline = true, streamingUrl = null))
        assertNull(resolveTrackPlaybackUrl(null, isOffline = true, streamingUrl = "https://stream"))
        assertEquals(
            "https://stream",
            resolveTrackPlaybackUrl(null, isOffline = false, streamingUrl = "https://stream"))
    }

    @Test
    fun automaticModeFollowsInternetAndManualOfflineStaysPinned() {
        assertTrue(isOfflineModeActive(OfflineModePreference.Automatic, InternetState.Unavailable))
        assertFalse(isOfflineModeActive(OfflineModePreference.Automatic, InternetState.Available))
        assertFalse(isOfflineModeActive(OfflineModePreference.Automatic, InternetState.Checking))
        assertTrue(isOfflineModeActive(OfflineModePreference.Offline, InternetState.Available))
    }
}
