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

package org.spotube.spotube.modules.settings

import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import org.spotube.spotube.core.network.InternetConnectivityRepository
import org.spotube.spotube.core.network.InternetState
import org.spotube.spotube.modules.downloads.DownloadedTrackRepository
import org.spotube.plugin_interfaces.plugin_apis.metadata.track.MetadataTrack
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch

data class OfflineModeUiState(
    val preference: OfflineModePreference = OfflineModePreference.Automatic,
    val internet: InternetState = InternetState.Checking,
    val isOffline: Boolean = false,
    val downloadedTrackIds: Set<String> = emptySet(),
    val localMediaRevision: Long = 0L
) {
    val isManualOffline: Boolean get() = preference == OfflineModePreference.Offline
}

internal fun isOfflineModeActive(
    preference: OfflineModePreference,
    internet: InternetState
): Boolean = preference == OfflineModePreference.Offline || internet == InternetState.Unavailable

class OfflineModeViewModel(
    private val settingsRepository: SettingsRepository,
    internetConnectivityRepository: InternetConnectivityRepository,
    private val downloadedTrackRepository: DownloadedTrackRepository
) : ViewModel() {
    val state: StateFlow<OfflineModeUiState> = combine(
        settingsRepository.userSettings,
        internetConnectivityRepository.state,
        downloadedTrackRepository.downloadedTrackIds,
        downloadedTrackRepository.localMediaRevision
    ) { settings, internet, downloadedTrackIds, localMediaRevision ->
        val isOffline = isOfflineModeActive(settings.offlineMode, internet)
        OfflineModeUiState(settings.offlineMode, internet, isOffline, downloadedTrackIds, localMediaRevision)
    }.stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), OfflineModeUiState())

    fun setPreference(preference: OfflineModePreference) {
        viewModelScope.launch {
            val current = settingsRepository.userSettings.value
            settingsRepository.updateSettings(current.copy(offlineMode = preference))
        }
    }

    fun isTrackAvailable(track: MetadataTrack, current: OfflineModeUiState = state.value): Boolean {
        return !current.isOffline || track.id in current.downloadedTrackIds ||
            downloadedTrackRepository.hasDownloadedCopy(track)
    }
}
