/*
 * Copyright (C) 2026 Kingkor Roy Tirtho and Spotube Contributors
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package org.spotube.spotube.core.network

import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import platform.Network.NWPathMonitor
import platform.darwin.dispatch_get_main_queue

actual fun observeInternetConnectivity(): Flow<Boolean> = callbackFlow {
    val monitor = NWPathMonitor()
    monitor.setPathUpdateHandler { path ->
        trySend(path.status == platform.Network.NWPathStatusSatisfied)
    }
    monitor.startWithQueue(dispatch_get_main_queue())

    awaitClose { monitor.cancel() }
}
