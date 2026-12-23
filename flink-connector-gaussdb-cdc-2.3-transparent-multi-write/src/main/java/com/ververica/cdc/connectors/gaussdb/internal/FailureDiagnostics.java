/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.ververica.cdc.connectors.gaussdb.internal;

import java.sql.SQLException;

/** Diagnostics shared by the task and the CDC fetcher, without payload or connection details. */
final class FailureDiagnostics {
    private FailureDiagnostics() {}

    static String describe(String phase, Throwable failure, String feedbackAge) {
        // An outer SQLException created by the connector can lack the driver's SQLSTATE.
        SQLException best = null;
        for (int depth = 0; failure != null && depth < 16; depth++, failure = failure.getCause()) {
            if (!(failure instanceof SQLException)) continue;
            SQLException sql = (SQLException) failure;
            if (sql.getSQLState() != null && !sql.getSQLState().isEmpty()) {
                best = sql;
                break;
            }
            if (best == null || sql.getErrorCode() != 0) best = sql;
        }
        String state = best == null ? null : best.getSQLState();
        return "phase="
                + phase
                + ", sqlState="
                + (state == null || state.isEmpty() ? "unavailable" : state)
                + ", errorCode="
                + (best == null ? "unavailable" : best.getErrorCode())
                + ", statusFeedbackAgeMs="
                + feedbackAge;
    }
}
