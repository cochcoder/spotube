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

package org.spotube.spotube.modules.shell

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.widthIn
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.runtime.Composable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.unit.dp
import com.composeunstyled.Text
import org.jetbrains.compose.resources.stringResource
import org.spotube.millennium.composables.MillenniumButton
import org.spotube.millennium.composables.MillenniumButtonStyle
import org.spotube.millennium.theme.MillenniumTheme
import org.spotube.millennium.theme.millenniumSurface
import org.spotube.spotube.core.ui.theming.AppTheme
import org.spotube.spotube.core.ui.theming.appPanelBrush
import org.spotube.spotube.modules.settings.OfflineModeUiState
import org.spotube.spotube.modules.settings.OfflineModePreference
import spotube.composeapp.generated.resources.Res
import spotube.composeapp.generated.resources.offline_mode_action_automatic
import spotube.composeapp.generated.resources.offline_mode_action_keep_offline
import spotube.composeapp.generated.resources.offline_mode_status_automatic
import spotube.composeapp.generated.resources.offline_mode_status_manual

@Composable
internal fun OfflineModeBanner(
    state: OfflineModeUiState,
    onPreferenceChange: (OfflineModePreference) -> Unit,
    modifier: Modifier = Modifier
) {
    Row(
        modifier
            .fillMaxWidth()
            .widthIn(max = 720.dp)
            .millenniumSurface(
                background = appPanelBrush(),
                shape = RoundedCornerShape(12.dp),
                borderColor = MillenniumTheme.colors.border,
                borderWidth = 1.dp,
                innerGlowColor = MillenniumTheme.colors.highlight.copy(alpha = 0.2f)
            )
            .padding(horizontal = 14.dp, vertical = 10.dp),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(12.dp)
    ) {
        Text(
            stringResource(
                if (state.isManualOffline) Res.string.offline_mode_status_manual
                else Res.string.offline_mode_status_automatic
            ),
            modifier = Modifier.weight(1f),
            style = AppTheme.typography.bodySmall,
            color = AppTheme.colors.onSurface
        )
        MillenniumButton(
            onClick = {
                onPreferenceChange(
                    if (state.isManualOffline) OfflineModePreference.Automatic
                    else OfflineModePreference.Offline
                )
            },
            style = MillenniumButtonStyle.Secondary
        ) {
            Text(
                stringResource(
                    if (state.isManualOffline) Res.string.offline_mode_action_automatic
                    else Res.string.offline_mode_action_keep_offline
                ),
                style = AppTheme.typography.labelSmall
            )
        }
    }
}
