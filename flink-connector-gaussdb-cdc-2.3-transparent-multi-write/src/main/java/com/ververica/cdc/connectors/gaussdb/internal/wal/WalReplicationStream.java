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

package com.ververica.cdc.connectors.gaussdb.internal.wal;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import org.apache.flink.annotation.Internal;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * WAL replication stream for GaussDB using mppdb_decoding plugin with parallel decoding support.
 *
 * <p>This implementation supports:
 *
 * <ul>
 *   <li>mppdb_decoding plugin with binary format (decode-style='b')
 *   <li>Parallel decoding (parallel-decode-num=1~20)
 *   <li>Batch sending mode (sending-batch=true)
 *   <li>Both JDBC replication API and SQL function fallback
 * </ul>
 *
 * <p>Requirements:
 *
 * <ul>
 *   <li>wal_level = logical
 *   <li>Replication slot created with mppdb_decoding plugin
 *   <li>GaussDB JDBC driver with replication API support
 * </ul>
 */
@Internal
public class WalReplicationStream {

    private static final Logger LOG = LoggerFactory.getLogger(WalReplicationStream.class);

    /** Ordinary SQL metadata session; never used as the native COPY transport. */
    private volatile Connection connection;

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final String slotName;
    private final String pluginName;
    private final int parallelDecodeNum;
    private final String decodeStyle;
    private final boolean sendingBatch;
    private final int fetchSize;
    /**
     * Optional dedicated port for replication streaming. When non-null, {@link
     * #buildReplicationUrl(String)} will rewrite the host:port segment of the main JDBC URL so that
     * the replication connection targets this port instead of the main data port. This is required
     * for GaussDB with enable_thread_pool=on where the main port (e.g. 8000) only serves regular
     * JDBC and the HA port (e.g. 8001) must be used for replication=database.
     */
    private final Integer replicationPort;

    private String lastLsn;
    private volatile boolean running = false;
    private boolean useReplicationApi = false;
    // SQL peek does not move the server slot. Keep the LSN of every row read since the last
    // completed checkpoint so later peeks can skip that prefix while still retaining it for replay.
    private final List<String> sqlUnacknowledgedLsns = new ArrayList<>();
    private boolean cnDecode;
    private boolean hcsMultiPrimary;
    private Properties connectionProperties;

    public void setHcsMultiPrimary(boolean enabled, Properties properties) {
        if (enabled
                && (cnDecode
                        || parallelDecodeNum < 2
                        || !"j".equalsIgnoreCase(decodeStyle)
                        || sendingBatch
                        || replicationPort != null)) {
            throw new IllegalArgumentException(
                    "HCS multi-primary requires JSON unbatched decoding, no CN mode and no replication.port override (CMS resolves tenant endpoints)");
        }
        hcsMultiPrimary = enabled;
        connectionProperties = new Properties();
        if (properties != null) {
            connectionProperties.putAll(properties);
        }
    }

    private final List<WalChange> cnTransaction = new ArrayList<>();
    private long cnTransactionCsn;
    private boolean cnTransactionOpen;

    /** Opt-in CN CSN-ordered JSON transport. Requires server-side CN decoding configuration. */
    public void setCnDecode(boolean enabled) {
        if (enabled && (parallelDecodeNum < 2 || !"j".equals(decodeStyle) || sendingBatch)) {
            throw new IllegalArgumentException(
                    "CN decoding currently requires parallel-decode-num >= 2, decode-style=j and sending-batch=false");
        }
        cnDecode = enabled;
    }

    private final MppdbBinaryDecoder binaryDecoder;

    /** JDBC replication stream (PGReplicationStream), may be null if API unavailable. */
    private Object replicationStream;

    /** Dedicated replication connection, separate from the main data connection. */
    private Connection replicationConnection;

    public WalReplicationStream(
            Connection connection,
            String jdbcUrl,
            String username,
            String password,
            String slotName,
            String pluginName,
            int parallelDecodeNum,
            String decodeStyle,
            boolean sendingBatch,
            int fetchSize) {
        this(
                connection,
                jdbcUrl,
                username,
                password,
                slotName,
                pluginName,
                parallelDecodeNum,
                decodeStyle,
                sendingBatch,
                fetchSize,
                null);
    }

    public WalReplicationStream(
            Connection connection,
            String jdbcUrl,
            String username,
            String password,
            String slotName,
            String pluginName,
            int parallelDecodeNum,
            String decodeStyle,
            boolean sendingBatch,
            int fetchSize,
            Integer replicationPort) {
        this.connection = connection;
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.slotName = slotName;
        this.pluginName = pluginName;
        this.parallelDecodeNum = parallelDecodeNum;
        this.decodeStyle = decodeStyle;
        this.sendingBatch = sendingBatch;
        this.fetchSize = fetchSize;
        this.replicationPort = replicationPort;
        this.binaryDecoder = new MppdbBinaryDecoder();
    }

    /**
     * Initialize the replication stream.
     *
     * <p>Creates the replication slot if it doesn't exist, then tries to establish a streaming
     * replication connection via JDBC API. Falls back to SQL function-based polling if the
     * replication API is not available.
     */
    public void initialize() throws SQLException {
        initialize(hcsMultiPrimary ? ReplicationPosition.MULTI_PRIMARY_START : "0/0");
    }

    /**
     * Ensure that the logical slot exists before a JDBC snapshot starts and return its WAL
     * position. Creating the slot before the SELECT snapshot is essential: otherwise WAL generated
     * while the snapshot is running is not retained and can be lost at the snapshot/stream handoff.
     */
    public String prepareSlotForSnapshot() throws SQLException {
        if (hcsMultiPrimary) {
            throw new SQLException(
                    "HCS snapshot handoff is not verified; use incremental mode with a pre-created slot");
        }
        String slotLsn = null;
        if (!slotExists()) {
            slotLsn = createSlot();
        }
        if (slotLsn == null || slotLsn.isEmpty()) {
            // A CN CSN slot cannot use this node's local WAL LSN as its resume token.
            slotLsn = cnDecode ? "0/0" : getCurrentLsn();
        }
        LOG.info("Prepared replication slot '{}' for snapshot at LSN {}", slotName, slotLsn);
        return slotLsn;
    }

    /**
     * Initialize the replication stream with a specific starting LSN.
     *
     * <p>After an initial snapshot has been taken, pass the LSN recorded just before the snapshot
     * started so that WAL streaming skips changes already captured by the snapshot.
     *
     * @param startLsn the WAL LSN to start streaming from (e.g. "0/0" for beginning of slot, or a
     *     specific LSN string like "0/12345678" to skip already-snapshot data)
     */
    public void initialize(String startLsn) throws SQLException {
        LOG.info(
                "Initializing WAL replication stream: slot={}, plugin={}, parallel-decode-num={}, decode-style={}, sending-batch={}, startLsn={}",
                slotName,
                pluginName,
                parallelDecodeNum,
                decodeStyle,
                sendingBatch,
                startLsn);

        if (hcsMultiPrimary) {
            ReplicationPosition.requireMultiPrimary(startLsn);
            if (!slotExists()) {
                throw new SQLException(
                        "HCS multi-primary requires a pre-created logical slot in the target tenant/database; automatic slot creation is not yet verified");
            }
        }
        // The source normally prepares the slot before taking a JDBC snapshot so that changes
        // committed during the snapshot are retained. Keep this fallback for streaming-only mode.
        if (!hcsMultiPrimary && !slotExists()) {
            createSlot();
        }

        // Use the provided startLsn instead of always starting from "0/0".
        // - "0/0" means from the beginning of the slot (used when no snapshot was taken).
        // - A specific LSN (e.g. recorded before snapshot) skips already-snapshot data
        //   and avoids emitting duplicate INSERT events for rows already collected by
        //   the initial snapshot query.
        // For streaming replication API: the stream starts from the slot position
        // automatically, so lastLsn is only used for SQL function fallback.
        lastLsn = startLsn;
        LOG.info("Starting from LSN: {} (snapshot-start LSN)", lastLsn);

        // Try JDBC replication API first
        try {
            initializeReplicationApi();
            useReplicationApi = true;
            LOG.info("Using JDBC replication API for streaming");
        } catch (Exception e) {
            if (cnDecode || hcsMultiPrimary) {
                close();
                throw new SQLException(
                        "Configured replication protocol initialization failed; SQL decoding fallback is disabled",
                        e);
            }
            LOG.info(
                    "JDBC replication API not available, falling back to SQL function polling: {}",
                    e.getMessage());
            useReplicationApi = false;
        }

        // SQL function fallback path: pg_logical_slot_peek_changes(NULL, ...)
        // reads from the slot's restart_lsn, which may be earlier than
        // confirmed_flush and include WAL records already captured by the
        // JDBC snapshot. Advance the slot to startLsn so that the first
        // read only picks up changes after the snapshot position.
        if (!useReplicationApi && !"0/0".equals(startLsn)) {
            try {
                advanceSlot(startLsn);
                LOG.info(
                        "Advanced slot '{}' to snapshot LSN {} for SQL function polling",
                        slotName,
                        startLsn);
            } catch (Exception e) {
                LOG.warn(
                        "Failed to advance slot '{}' to snapshot LSN: {}",
                        slotName,
                        e.getMessage());
            }
        }

        running = true;
    }

    /**
     * Try to initialize using GaussDB JDBC replication API.
     *
     * <p>HCS opens a dedicated gaussdb replication session through CMS with thread-pool routing
     * disabled. The existing tenant connection remains the SQL session for slot checks. SQL polling
     * fallback is only permitted for ordinary logical decoding.
     */
    private void initializeReplicationApi() throws Exception {
        if (hcsMultiPrimary) {
            Properties auth = new Properties();
            if (connectionProperties != null) auth.putAll(connectionProperties);
            auth.setProperty("user", username);
            auth.setProperty("password", password);
            auth.setProperty("allowConnThreadPool", "false");
            com.huawei.gaussdb.jdbc.PGProperty.REPLICATION.set(auth, "database");
            com.huawei.gaussdb.jdbc.PGProperty.PREFER_QUERY_MODE.set(auth, "simple");
            com.huawei.gaussdb.jdbc.PGProperty.ASSUME_MIN_SERVER_VERSION.set(auth, "9.4");
            replicationConnection = DriverManager.getConnection(jdbcUrl, auth);
            if (replicationConnection == connection)
                throw new SQLException("Driver reused the SQL session for native replication");
            if (replicationConnection instanceof com.huawei.gaussdb.jdbc.core.BaseConnection) {
                Object executor =
                        ((com.huawei.gaussdb.jdbc.core.BaseConnection) replicationConnection)
                                .getQueryExecutor();
                if (executor != null
                        && connection instanceof com.huawei.gaussdb.jdbc.core.BaseConnection
                        && executor
                                == ((com.huawei.gaussdb.jdbc.core.BaseConnection) connection)
                                        .getQueryExecutor())
                    throw new SQLException("SQL and native replication share a QueryExecutor");
                Object protocol =
                        ((com.huawei.gaussdb.jdbc.core.BaseConnection) replicationConnection)
                                .getReplicationProtocol();
                LOG.info(
                        "HCS native replication connection class={}, protocol class={}",
                        replicationConnection.getClass().getName(),
                        protocol == null ? "null" : protocol.getClass().getName());
            }
            LOG.info("HCS SQL and native COPY use separate connection objects");
        } else {
            String replUrl = buildReplicationUrl(jdbcUrl);
            LOG.info("Attempting to create replication connection: {}", replUrl);
            Properties auth = new Properties();
            if (connectionProperties != null) {
                auth.putAll(connectionProperties);
            }
            auth.setProperty("user", username);
            auth.setProperty("password", password);
            replicationConnection = DriverManager.getConnection(replUrl, auth);
        }

        String driverPackage = "com.huawei.gaussdb.jdbc";
        Class<?> pgConnectionClass =
                Class.forName(
                        driverPackage + ".PGConnection",
                        false,
                        replicationConnection.getClass().getClassLoader());

        if (!pgConnectionClass.isInstance(replicationConnection)) {
            throw new IllegalStateException(
                    "Replication connection is not a PGConnection instance");
        }

        // Get replication API: conn.getReplicationAPI()
        Method getReplicationAPI = pgConnectionClass.getMethod("getReplicationAPI");
        Object replApi = getReplicationAPI.invoke(replicationConnection);

        // Build replication stream options
        Properties slotOptions = buildSlotOptions();

        // Create logical replication stream via reflection
        // replApi.replicationStream().logical().withSlotName(slotName).withSlotOption(...).start()
        Method replicationStreamMethod = replApi.getClass().getMethod("replicationStream");
        Object streamBuilder = replicationStreamMethod.invoke(replApi);

        Method logicalMethod = streamBuilder.getClass().getMethod("logical");
        Object logicalBuilder = logicalMethod.invoke(streamBuilder);

        Method withSlotNameMethod =
                logicalBuilder.getClass().getMethod("withSlotName", String.class);
        Object slotBuilder = withSlotNameMethod.invoke(logicalBuilder, slotName);

        if (hcsMultiPrimary
                && !Class.forName(
                                driverPackage
                                        + ".replication.fluent.logical.MultiPrimaryLogicalStreamBuilder",
                                false,
                                replicationConnection.getClass().getClassLoader())
                        .isInstance(logicalBuilder)) {
            throw new SQLException(
                    "HCS multi-primary requested but driver returned an ordinary logical builder; verify CMS/tenant configuration and the 507 driver");
        }
        if ((cnDecode || hcsMultiPrimary) && lastLsn != null && !"0/0".equals(lastLsn)) {
            Class<?> positionClass =
                    Class.forName(
                            driverPackage + ".replication.LogSequenceNumber",
                            false,
                            replicationConnection.getClass().getClassLoader());
            Object position =
                    positionClass.getMethod("valueOf", String.class).invoke(null, lastLsn);
            slotBuilder
                    .getClass()
                    .getMethod("withStartPosition", positionClass)
                    .invoke(slotBuilder, position);
        }

        // Set slot options
        if (slotOptions != null && !slotOptions.isEmpty()) {
            Method withSlotOptionMethod =
                    slotBuilder.getClass().getMethod("withSlotOption", String.class, String.class);
            for (String key : slotOptions.stringPropertyNames()) {
                withSlotOptionMethod.invoke(slotBuilder, key, slotOptions.getProperty(key));
            }
        }

        // Start the stream
        Method startMethod = slotBuilder.getClass().getMethod("start");
        replicationStream = startMethod.invoke(slotBuilder);
        if (hcsMultiPrimary
                && !Class.forName(
                                driverPackage + ".replication.MultiPrimaryReplicationStream",
                                false,
                                replicationConnection.getClass().getClassLoader())
                        .isInstance(replicationStream)) {
            throw new SQLException(
                    "HCS multi-primary requested but driver returned an ordinary replication stream");
        }

        LOG.info("JDBC replication stream started successfully");
    }

    /**
     * Build a replication-compatible JDBC URL from the original URL.
     *
     * <p>Adds or ensures the following parameters in the URL:
     *
     * <ul>
     *   <li>replication=database - required for logical replication streaming
     *   <li>preferQueryMode=simple - required for replication protocol
     *   <li>assumeMinServerVersion=9.4 - for replication protocol compatibility
     * </ul>
     */
    private String buildReplicationUrl(String originalUrl) {
        String url = originalUrl;

        // If a dedicated replication port is configured (typically the GaussDB HA port
        // when enable_thread_pool=on), rewrite the host:port segment of the JDBC URL so
        // that the replication connection targets the HA port instead of the main data port.
        if (replicationPort != null) {
            String rewritten =
                    url.replaceFirst(
                            "(jdbc:gaussdb://[^:/?]+):\\d+(/)", "$1:" + replicationPort + "$2");
            if (!rewritten.equals(url)) {
                LOG.info(
                        "Using dedicated replication port {} for GaussDB WAL streaming (replication URL rewritten)",
                        replicationPort);
                url = rewritten;
            } else {
                LOG.warn(
                        "replicationPort={} configured but could not rewrite host:port in URL [{}]; falling back to main port",
                        replicationPort,
                        url);
            }
        }

        // Remove trailing slash after database name if present
        // and ensure we can append parameters properly
        if (!url.contains("?")) {
            url += "?";
        } else {
            url += "&";
        }

        // Add replication parameters (don't duplicate if already present)
        if (!url.contains("replication=")) {
            url += "replication=database&";
        }
        if (!url.contains("preferQueryMode=")) {
            url += "preferQueryMode=simple&";
        }
        if (!url.contains("assumeMinServerVersion=")) {
            url += "assumeMinServerVersion=9.4&";
        }

        // Remove trailing & or ?
        url = url.replaceAll("[&?]$", "");

        return url;
    }

    /** Build slot options for parallel decoding. */
    private Properties buildSlotOptions() {
        Properties props = new Properties();
        if (cnDecode) {
            props.setProperty("output-order", "1");
        }

        if (parallelDecodeNum > 1) {
            props.setProperty("parallel-decode-num", String.valueOf(parallelDecodeNum));
            props.setProperty("decode-style", decodeStyle);
            if (sendingBatch) {
                props.setProperty("sending-batch", "1");
            }
        }

        props.setProperty("include-xids", "1");
        props.setProperty("include-timestamp", "1");

        return props;
    }

    /**
     * Read pending changes from the WAL.
     *
     * @param maxChanges maximum number of changes to read
     * @return list of WAL changes
     */
    public synchronized List<WalChange> readChanges(int maxChanges) throws SQLException {
        if (useReplicationApi) {
            if ((hcsMultiPrimary || cnDecode) && !running)
                throw new SQLException(
                        "Ordered replication stream is no longer active; restart from checkpoint",
                        "08006");
            return readChangesFromReplicationApi(maxChanges);
        } else {
            return readChangesFromSqlFunction(maxChanges);
        }
    }

    /**
     * Send liveness feedback while SQL scanning or snapshot publication pauses WAL reads. Applied
     * and flushed positions remain those of the last completed checkpoint. This uses the same
     * monitor as readChanges/acknowledgeLsn: the driver is never accessed concurrently by them.
     */
    public synchronized void sendStatus() throws SQLException {
        if (!running || !useReplicationApi || replicationStream == null)
            throw new SQLException("Native replication stream is not active", "08006");
        try {
            if ((Boolean)
                    replicationStream.getClass().getMethod("isClosed").invoke(replicationStream))
                throw new SQLException("Native replication stream is closed", "08006");
            replicationStream.getClass().getMethod("forceUpdateStatus").invoke(replicationStream);
        } catch (java.lang.reflect.InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof SQLException) throw (SQLException) cause;
            throw new SQLException("Failed to send replication status feedback", cause);
        } catch (SQLException e) {
            throw e;
        } catch (Exception e) {
            throw new SQLException("Failed to send replication status feedback", e);
        }
    }

    /**
     * The caller owns and closes the SQL session after startup/snapshot SQL is finished. Native
     * streaming, feedback and checkpoint ACK need only the dedicated COPY connection. SQL helpers
     * deliberately fail after detachment; they must never execute a query on an active COPY stream.
     */
    public synchronized void detachSqlConnection() throws SQLException {
        if (!hcsMultiPrimary || !running || !useReplicationApi || replicationStream == null)
            throw new SQLException(
                    "SQL session can only be detached from an initialized HCS native stream",
                    "55000");
        connection = null;
    }

    private Connection requireSqlConnection() throws SQLException {
        Connection sql = connection;
        if (sql == null)
            throw new SQLException(
                    "SQL session is detached; use a separate administrative connection", "55000");
        return sql;
    }

    /**
     * Read changes using JDBC replication API (streaming mode).
     *
     * <p>Uses readPending() to read available batches from the replication stream. After each
     * batch, sends a status update WITHOUT advancing applied/flushed, which allows the server to
     * send more data. This is necessary because mppdb_decoding with sending-batch=1 accumulates
     * data into 1MB batches, and the server waits for client acknowledgement (status update) before
     * sending subsequent batches.
     *
     * <p>For decode-style=b (binary), each batch contains compact binary-encoded change events
     * decoded by MppdbBinaryDecoder. For decode-style=j (JSON), each batch contains newline-
     * separated JSON change events.
     */
    private List<WalChange> readChangesFromReplicationApi(int maxChanges) throws SQLException {
        List<WalChange> changes = new ArrayList<>();

        try {
            // Check if stream is still active
            Method isClosedMethod = replicationStream.getClass().getMethod("isClosed");
            boolean isClosed = (Boolean) isClosedMethod.invoke(replicationStream);
            if (isClosed) {
                running = false;
                throw new SQLException("Native replication stream is closed", "08006");
            }

            LOG.debug(
                    "Replication stream alive, useReplicationApi={}, lastLsn={}",
                    useReplicationApi,
                    lastLsn);

            // Read changes using readPending() (non-blocking).
            // If readPending() returns null, the caller will sleep and retry.
            Method readPendingMethod = replicationStream.getClass().getMethod("readPending");
            Method forceUpdateStatusMethod =
                    replicationStream.getClass().getMethod("forceUpdateStatus");

            int batchCount = 0;
            while (changes.size() < maxChanges) {
                // Force status update before reading to trigger server to send data.
                if (batchCount == 0) {
                    forceUpdateStatusMethod.invoke(replicationStream);
                    // Brief pause after forceUpdateStatus to allow the server to push data.
                    // Without this, readPending() may return null on the very first call
                    // before the server has had time to respond to the status update.
                    try {
                        Thread.sleep(50);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }

                ByteBuffer buffer = (ByteBuffer) readPendingMethod.invoke(replicationStream);
                if (buffer == null || !buffer.hasRemaining()) {
                    // No more data currently available in buffer.
                    // If this is the very first read attempt and we got nothing,
                    // try once more after a short wait - the replication stream
                    // may need a moment to deliver the first batch.
                    if (batchCount == 0) {
                        try {
                            Thread.sleep(100);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                        forceUpdateStatusMethod.invoke(replicationStream);
                        buffer = (ByteBuffer) readPendingMethod.invoke(replicationStream);
                        if (buffer == null || !buffer.hasRemaining()) {
                            break;
                        }
                    } else {
                        // Return what we have so far; the caller will poll again.
                        break;
                    }
                }

                batchCount++;
                byte[] data = new byte[buffer.remaining()];
                buffer.get(data);

                // Capture the receive LSN for this replication record before decoding it. Serial
                // mppdb_decoding records do not embed an LSN in their JSON/text payload, so using
                // the previous value of lastLsn would make the first valid record look stale.
                String recordLsn = getLastReceiveLsn();
                if (recordLsn == null) {
                    if (hcsMultiPrimary) {
                        throw new SQLException(
                                "HCS driver returned no replication position; refusing to decode");
                    }
                    recordLsn = lastLsn;
                }

                // Decode the batch based on the actual output format.
                // When parallelDecodeNum > 1, mppdb_decoding outputs in the format
                // specified by decode-style (b=binary, j=json, t=text).
                // When parallelDecodeNum == 1 (serial decoding), mppdb_decoding
                // outputs text format for BEGIN/COMMIT and JSON for data changes.
                // Since we don't pass decode-style to the slot in serial mode,
                // we must NOT use the binary decoder regardless of the decodeStyle
                // config value.
                List<WalChange> batchChanges;
                if (cnDecode || hcsMultiPrimary) {
                    try {
                        batchChanges = parseCnRecord(data, recordLsn);
                    } catch (SQLException | RuntimeException malformed) {
                        // readPending already consumed this frame. Never let a subsequent poll
                        // publish the remaining transaction with the failed change missing.
                        cnTransaction.clear();
                        cnTransactionOpen = false;
                        running = false;
                        throw malformed;
                    }
                } else if (parallelDecodeNum > 1 && "b".equals(decodeStyle)) {
                    // Binary format: use MppdbBinaryDecoder
                    batchChanges = binaryDecoder.decodeBatch(data);
                } else if (parallelDecodeNum > 1 && "j".equals(decodeStyle)) {
                    // Parallel JSON mode may frame multiple JSON objects in one replication batch.
                    batchChanges = parseJsonBatch(data, recordLsn);
                } else {
                    // JSON/text format: parse each record individually.
                    // mppdb_decoding serial mode outputs one record per readPending()
                    // call (BEGIN, COMMIT as text; INSERT/UPDATE/DELETE as JSON).
                    batchChanges = parseReplicationRecord(data, recordLsn);
                }

                changes.addAll(batchChanges);

                // Update last LSN from decoded changes
                if (!batchChanges.isEmpty()) {
                    WalChange lastChange = batchChanges.get(batchChanges.size() - 1);
                    if (lastChange.getLsn() != null) {
                        lastLsn = lastChange.getLsn();
                    }
                }

                // Also try to get LSN directly from the stream (more reliable
                // for flow control than extracting from decoded data)
                String streamLsn = (cnDecode || hcsMultiPrimary) ? null : recordLsn;
                if (streamLsn != null) {
                    lastLsn = streamLsn;
                }

                // Keep the replication connection alive, but acknowledge applied/flushed LSNs only
                // after a completed Flink checkpoint via acknowledgeLsn().
                forceUpdateStatusMethod.invoke(replicationStream);

                if (batchCount >= 100) {
                    // Safety: don't read too many batches in one call
                    break;
                }
            }

            if (batchCount > 0) {
                LOG.debug(
                        "Read {} changes from {} batches via replication API",
                        changes.size(),
                        batchCount);
            }
        } catch (java.lang.reflect.InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof SQLException) {
                throw (SQLException) cause;
            }
            throw new SQLException("Failed to read from replication stream", cause);
        } catch (SQLException e) {
            throw e;
        } catch (Exception e) {
            throw new SQLException("Failed to read from replication stream", e);
        }

        return changes;
    }

    /**
     * Get the last received LSN from the replication stream.
     *
     * <p>This is more reliable for flow control than extracting LSN from decoded data, because the
     * stream-level LSN is always available and tracks the server's send position.
     */
    private String getLastReceiveLsn() {
        try {
            Method getLastReceiveLSN = replicationStream.getClass().getMethod("getLastReceiveLSN");
            Object lsnObj = getLastReceiveLSN.invoke(replicationStream);
            if (lsnObj != null) {
                return (String) lsnObj.getClass().getMethod("asString").invoke(lsnObj);
            }
        } catch (Exception e) {
            LOG.debug("Could not get last receive LSN: {}", e.getMessage());
        }
        return null;
    }

    /**
     * Update the flushed LSN on the replication stream to acknowledge processed changes.
     *
     * <p>This is critical for flow control: the server monitors the client's flushed LSN to
     * determine when it can send more data. Without updating this, the server stops sending after a
     * few batches.
     */
    private void updateFlushedLsn(String lsn) throws SQLException {
        try {
            Class<?> lsnClass =
                    Class.forName(
                            "com.huawei.gaussdb.jdbc.replication.LogSequenceNumber",
                            false,
                            replicationStream.getClass().getClassLoader());
            Method valueOfMethod = lsnClass.getMethod("valueOf", String.class);
            Object lsnObj = valueOfMethod.invoke(null, lsn);

            Method setAppliedLSN =
                    replicationStream.getClass().getMethod("setAppliedLSN", lsnClass);
            setAppliedLSN.invoke(replicationStream, lsnObj);
            Method setFlushedLSN =
                    replicationStream.getClass().getMethod("setFlushedLSN", lsnClass);
            setFlushedLSN.invoke(replicationStream, lsnObj);
        } catch (Exception e) {
            throw new SQLException("Could not update applied/flushed LSN " + lsn, e);
        }
    }

    /**
     * Parse a single replication record from mppdb_decoding output.
     *
     * <p>In serial mode (parallelDecodeNum=1), mppdb_decoding outputs one record per readPending()
     * call. The format is mixed:
     *
     * <ul>
     *   <li>BEGIN/COMMIT: plain text, e.g. "BEGIN 332556" or "COMMIT 332556 CSN 147390"
     *   <li>Data changes (INSERT/UPDATE/DELETE): JSON, e.g.
     *       {"table_name":"public.t","op_type":"INSERT","columns_name":[...],...}
     * </ul>
     *
     * <p>This method detects the format and delegates to the appropriate parser.
     *
     * @param data raw bytes from readPending()
     * @return list of parsed WalChange records (usually 1, may be empty for non-data records)
     */
    private List<WalChange> parseReplicationRecord(byte[] data) throws SQLException {
        return parseReplicationRecord(data, lastLsn);
    }

    /** CN delivers one ordered transaction at a time; publish only its complete COMMIT. */
    private List<WalChange> parseCnRecord(byte[] data, String position) throws SQLException {
        if (hcsMultiPrimary) {
            ReplicationPosition.requireMultiPrimary(position);
        }
        String text = decodeUtf8Strict(data).trim();
        if (text.startsWith("BEGIN")) {
            if (cnTransactionOpen) {
                throw new SQLException(
                        "Overlapping CN transactions are not supported by this transport");
            }
            java.util.regex.Matcher csn =
                    java.util.regex.Pattern.compile("CSN:\\s*(\\d+)").matcher(text);
            if (hcsMultiPrimary) {
                cnTransactionCsn =
                        ReplicationPosition.requireMultiPrimary(position).asLongArray()[0];
            } else {
                if (!csn.find()) {
                    throw new SQLException("CN BEGIN does not contain a CSN");
                }
                cnTransactionCsn = Long.parseLong(csn.group(1));
            }
            cnTransactionOpen = true;
            cnTransaction.clear();
            return java.util.Collections.emptyList();
        }
        if (text.startsWith("COMMIT")) {
            if (!cnTransactionOpen || position == null) {
                throw new SQLException("CN COMMIT has no open transaction or resume position");
            }
            for (WalChange change : cnTransaction) {
                change.setLsn(position);
                change.setCsn(cnTransactionCsn);
            }
            List<WalChange> committed = new ArrayList<>(cnTransaction);
            cnTransaction.clear();
            cnTransactionOpen = false;
            lastLsn = position;
            return committed;
        }
        if (text.startsWith("{")) {
            if (!cnTransactionOpen) {
                throw new SQLException("CN DML outside a transaction");
            }
            WalChange change = parseChangeData(position, 0, text);
            if (change == null || change.getType() == WalChange.ChangeType.UNKNOWN) {
                throw new SQLException("Unsupported CN DML payload");
            }
            if (hcsMultiPrimary && (change.getSchema() == null || change.getTable() == null)) {
                throw new SQLException(
                        "HCS DML has no table identity; refusing to advance checkpoint");
            }
            cnTransaction.add(change);
            return java.util.Collections.emptyList();
        }
        throw new SQLException("Unsupported CN record type; refusing to advance checkpoint");
    }

    private static String decodeUtf8Strict(byte[] data) throws SQLException {
        try {
            return java.nio.charset.StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                    .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(data))
                    .toString();
        } catch (java.nio.charset.CharacterCodingException e) {
            throw new SQLException(
                    "Logical replication payload is not valid UTF-8; check the database and JDBC client encoding",
                    e);
        }
    }

    private List<WalChange> parseReplicationRecord(byte[] data, String recordLsn)
            throws SQLException {
        List<WalChange> changes = new ArrayList<>();
        if (data == null || data.length == 0) {
            return changes;
        }

        String text = new String(data, java.nio.charset.StandardCharsets.UTF_8).trim();
        if (text.isEmpty()) {
            return changes;
        }

        // Delegate to parseChangeData which handles all formats:
        // BEGIN, COMMIT (text), JSON objects ({...}), and text-style changes (INSERT: ...)
        WalChange change = parseChangeData(recordLsn, 0, text);
        if (change != null) {
            changes.add(change);
        }

        return changes;
    }

    /**
     * Parse a batch of JSON-encoded change events.
     *
     * <p>When decode-style=j (or default), mppdb_decoding outputs change events as JSON strings.
     * With sending-batch=1, multiple JSON events are concatenated into a single batch with binary
     * framing. The format is: [2-byte length prefix][JSON data] repeated, with possible
     * BEGIN/COMMIT markers.
     */
    private List<WalChange> parseJsonBatch(byte[] data) throws SQLException {
        return parseJsonBatch(data, lastLsn);
    }

    private List<WalChange> parseJsonBatch(byte[] data, String recordLsn) throws SQLException {
        return WalJsonDecoder.decodeBatch(
                new String(data, java.nio.charset.StandardCharsets.UTF_8), recordLsn);
    }

    /** Read changes using SQL function pg_logical_slot_peek_changes (fallback mode). */
    private List<WalChange> readChangesFromSqlFunction(int maxChanges) throws SQLException {
        List<WalChange> changes = new ArrayList<>();

        // Build the SQL query with slot options
        // Note: GaussDB pg_logical_slot_peek_changes returns columns: location, xid, data
        // (not lsn like PostgreSQL). Using 'location' as alias for compatibility.
        StringBuilder optionBuilder = new StringBuilder();
        optionBuilder.append("'include-xids', '1'");

        if (parallelDecodeNum > 1) {
            optionBuilder
                    .append(", 'parallel-decode-num', '")
                    .append(parallelDecodeNum)
                    .append("'");
            // Note: decode-style and sending-batch are streaming-only options,
            // not supported by pg_logical_slot_peek_changes SQL function.
            // For SQL function mode, parallel-decode-num alone controls parallelism.
        }

        // GaussDB follows PostgreSQL's peek signature: the LSN argument is an upper bound, not a
        // start position. Keep it NULL and request the already-read prefix plus one new page. The
        // prefix remains on the server until a Flink checkpoint acknowledges it.
        int alreadyRead = sqlUnacknowledgedLsns.size();
        int queryLimit = (int) Math.min((long) Integer.MAX_VALUE, (long) alreadyRead + maxChanges);

        String sql =
                String.format(
                        "SELECT location AS lsn, xid, data FROM pg_logical_slot_peek_changes(?, %s, ?, %s)",
                        "NULL", optionBuilder);

        try (PreparedStatement stmt = requireSqlConnection().prepareStatement(sql)) {
            stmt.setFetchSize(fetchSize);
            stmt.setString(1, slotName);
            stmt.setInt(2, queryLimit);

            try (ResultSet rs = stmt.executeQuery()) {
                int rowIndex = 0;
                while (rs.next()) {
                    rowIndex++;
                    String lsn = rs.getString("lsn");
                    if (rowIndex <= alreadyRead) {
                        continue;
                    }
                    sqlUnacknowledgedLsns.add(lsn);
                    lastLsn = lsn;
                    long xid = rs.getLong("xid");
                    String data = rs.getString("data");

                    if (data != null && !data.isEmpty()) {
                        // GaussDB mppdb_decoding outputs JSON format when using
                        // pg_logical_slot_peek_changes with parallel-decode-num.
                        // Binary format (decode-style='b') is only available via
                        // streaming replication API, not SQL functions.
                        WalChange change = parseChangeData(lsn, xid, data);
                        if (change != null) {
                            changes.add(change);
                        }
                    }
                }
            }
        }

        return changes;
    }

    /**
     * Advance the replication slot to the last read LSN.
     *
     * <p>GaussDB uses pg_replication_slot_advance() instead of PostgreSQL's
     * pg_logical_slot_advance(). This method tries both for compatibility.
     */
    private void advanceSlot() throws SQLException {
        advanceSlot(lastLsn);
    }

    private void advanceSlot(String targetLsn) throws SQLException {
        if (targetLsn == null) {
            return;
        }
        Connection sqlConnection = requireSqlConnection();
        // Try GaussDB compatible function first, then PostgreSQL function
        String[] sqlCandidates = {
            "SELECT pg_replication_slot_advance(?, ?)", "SELECT pg_logical_slot_advance(?, ?)"
        };
        SQLException lastFailure = null;
        for (String sql : sqlCandidates) {
            try (PreparedStatement stmt = sqlConnection.prepareStatement(sql)) {
                stmt.setString(1, slotName);
                stmt.setString(2, targetLsn);
                stmt.execute();
                LOG.debug("Advanced slot {} to {} via {}", slotName, targetLsn, sql);
                return;
            } catch (SQLException e) {
                lastFailure = e;
                LOG.debug("Advance function not available: {} - {}", sql, e.getMessage());
            }
        }
        throw new SQLException(
                "Could not advance replication slot "
                        + slotName
                        + " to "
                        + targetLsn
                        + ": no compatible advance function succeeded",
                lastFailure);
    }

    /**
     * Parse change data from mppdb_decoding output.
     *
     * <p>Supports both text format (BEGIN/COMMIT/INSERT/UPDATE/DELETE) and JSON format output by
     * parallel decoding.
     */
    private WalChange parseChangeData(String lsn, long xid, String data) throws SQLException {
        if (data.trim().startsWith("{")) return WalJsonDecoder.decode(data, lsn, xid);
        WalChange change = new WalChange();
        change.setLsn(lsn);
        change.setXid(xid);
        change.setRawData(data);

        if (data.startsWith("BEGIN")) {
            change.setType(WalChange.ChangeType.BEGIN);
            // Try to parse CSN from: COMMIT ... CSN <number>
        } else if (data.startsWith("COMMIT")) {
            change.setType(WalChange.ChangeType.COMMIT);
            // Parse CSN from: COMMIT ... CSN <number>
            int csnIdx = data.indexOf("CSN ");
            if (csnIdx > 0) {
                try {
                    String csnStr = data.substring(csnIdx + 4).trim().split("\\s+")[0];
                    change.setCsn(Long.parseLong(csnStr));
                } catch (NumberFormatException e) {
                    LOG.debug("Failed to parse CSN from: {}", data);
                }
            }
        } else if (data.contains("INSERT")) {
            change.setType(WalChange.ChangeType.INSERT);
            parseTableAndColumns(data, change);
        } else if (data.contains("UPDATE")) {
            change.setType(WalChange.ChangeType.UPDATE);
            parseTableAndColumns(data, change);
        } else if (data.contains("DELETE")) {
            change.setType(WalChange.ChangeType.DELETE);
            parseTableAndColumns(data, change);
        } else {
            change.setType(WalChange.ChangeType.UNKNOWN);
        }

        return change;
    }

    /** Parse table name and column data from text format output. */
    private void parseTableAndColumns(String data, WalChange change) {
        // Text format: "INSERT: schema.table [col1=val1 col2=val2 ...]"
        try {
            int colonIdx = data.indexOf(':');
            if (colonIdx > 0) {
                String afterColon = data.substring(colonIdx + 1).trim();
                int bracketIdx = afterColon.indexOf('[');
                if (bracketIdx > 0) {
                    String tableRef = afterColon.substring(0, bracketIdx).trim();
                    int dotIdx = tableRef.lastIndexOf('.');
                    if (dotIdx > 0) {
                        change.setSchema(tableRef.substring(0, dotIdx));
                        change.setTable(tableRef.substring(dotIdx + 1));
                    } else {
                        change.setTable(tableRef);
                    }
                }
            }
        } catch (Exception e) {
            LOG.debug("Failed to parse table/columns from text: {}", data, e);
        }
    }

    /** Check if the replication slot exists. */
    private boolean slotExists() throws SQLException {
        String sql =
                hcsMultiPrimary
                        ? "SELECT 1 FROM gs_logical_replication_slot WHERE name = ?"
                        : "SELECT 1 FROM pg_get_replication_slots() WHERE slot_name = ?";
        try (PreparedStatement stmt = requireSqlConnection().prepareStatement(sql)) {
            stmt.setString(1, slotName);
            try (ResultSet rs = stmt.executeQuery()) {
                return rs.next();
            }
        }
    }

    /** Create a new logical replication slot with mppdb_decoding plugin. */
    private String createSlot() throws SQLException {
        LOG.info("Creating logical replication slot: {} with plugin: {}", slotName, pluginName);

        String sql =
                cnDecode
                        ? "SELECT * FROM pg_create_logical_replication_slot(?, ?, 1)"
                        : "SELECT * FROM pg_create_logical_replication_slot(?, ?)";
        try (PreparedStatement stmt = requireSqlConnection().prepareStatement(sql)) {
            stmt.setString(1, slotName);
            stmt.setString(2, pluginName);
            if (stmt.execute()) {
                try (ResultSet rs = stmt.getResultSet()) {
                    if (rs != null && rs.next()) {
                        String createdAt = rs.getString(2);
                        LOG.info(
                                "Successfully created replication slot '{}' at LSN {}",
                                slotName,
                                createdAt);
                        return createdAt;
                    }
                }
            }
        }

        LOG.info("Successfully created replication slot: {}", slotName);
        return null;
    }

    /**
     * Get the current WAL LSN position.
     *
     * <p>GaussDB uses pg_current_xlog_location() instead of PostgreSQL's pg_current_wal_lsn(). This
     * method tries both functions for compatibility.
     */
    private String getCurrentLsn() throws SQLException {
        Connection sqlConnection = requireSqlConnection();
        // GaussDB compatible function (preferred)
        String[] sqlCandidates = {
            "SELECT pg_current_xlog_location()", "SELECT pg_current_wal_lsn()"
        };
        for (String sql : sqlCandidates) {
            try (PreparedStatement stmt = sqlConnection.prepareStatement(sql);
                    ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    String result = rs.getString(1);
                    if (result != null) {
                        LOG.debug("Got current LSN via {}: {}", sql, result);
                        return result;
                    }
                }
            } catch (SQLException e) {
                LOG.debug("Function not available: {} - {}", sql, e.getMessage());
            }
        }
        return "0/0";
    }

    /** Return the database WAL position used as a coordinated snapshot boundary. */
    public String getCurrentLsnPosition() throws SQLException {
        return getCurrentLsn();
    }

    /**
     * Acknowledge an LSN after the corresponding Flink checkpoint completes.
     *
     * <p>SQL fallback advances the logical slot here rather than after every peek. The replication
     * API similarly delays its flushed position, so a task restored from the latest completed
     * checkpoint can replay every uncommitted record.
     */
    public synchronized void acknowledgeLsn(String lsn) throws SQLException {
        if (hcsMultiPrimary && lsn != null) {
            ReplicationPosition.requireMultiPrimary(lsn);
            if (!useReplicationApi || replicationStream == null) {
                throw new SQLException(
                        "HCS multi-primary checkpoint cannot be acknowledged without its native replication stream");
            }
        }
        if (lsn == null
                || "0/0".equals(lsn)
                || ReplicationPosition.MULTI_PRIMARY_START.equals(lsn)) {
            return;
        }
        if (useReplicationApi && replicationStream != null) {
            updateFlushedLsn(lsn);
            try {
                Method forceUpdateStatus =
                        replicationStream.getClass().getMethod("forceUpdateStatus");
                forceUpdateStatus.invoke(replicationStream);
            } catch (Exception e) {
                throw new SQLException("Failed to acknowledge replication LSN " + lsn, e);
            }
        } else {
            advanceSlot(lsn);
            int acknowledged = 0;
            while (acknowledged < sqlUnacknowledgedLsns.size()
                    && !isLsnNewer(sqlUnacknowledgedLsns.get(acknowledged), lsn)) {
                acknowledged++;
            }
            if (acknowledged > 0) {
                sqlUnacknowledgedLsns.subList(0, acknowledged).clear();
            }
        }
    }

    /** Drop the replication slot. */
    public void dropSlot() throws SQLException {
        LOG.info("Dropping replication slot: {}", slotName);

        String sql = "SELECT pg_drop_replication_slot(?)";
        try (PreparedStatement stmt = requireSqlConnection().prepareStatement(sql)) {
            stmt.setString(1, slotName);
            stmt.execute();
        }

        LOG.info("Successfully dropped replication slot: {}", slotName);
    }

    /** Close the replication stream. */
    public void close() {
        running = false;
        if (replicationStream != null) {
            try {
                Method closeMethod = replicationStream.getClass().getMethod("close");
                closeMethod.invoke(replicationStream);
            } catch (Exception e) {
                LOG.debug("Failed to close replication stream", e);
            } finally {
                replicationStream = null;
            }
        }
        if (replicationConnection != null && replicationConnection != connection) {
            try {
                replicationConnection.close();
            } catch (Exception e) {
                LOG.debug("Failed to close replication connection", e);
            }
        }
        replicationConnection = null;
        LOG.info("WAL replication stream closed");
    }

    public boolean isRunning() {
        return running;
    }

    public String getLastLsn() {
        return lastLsn;
    }

    public boolean isUseReplicationApi() {
        return useReplicationApi;
    }

    /**
     * Compare two WAL LSNs. Returns true if {@code lsn} is strictly after {@code reference}. LSNs
     * are compared numerically (segment number first, then offset).
     */
    public static boolean isLsnNewer(String lsn, String reference) {
        if (lsn == null || reference == null) {
            return false;
        }
        if (lsn.contains(",") || reference.contains(",")) {
            // Never turn an invalid/mismatched HCS position into "old data": that loses records.
            return ReplicationPosition.compare(lsn, reference) > 0;
        }
        try {
            return ReplicationPosition.compare(lsn, reference) > 0;
        } catch (Exception e) {
            return false;
        }
    }
}
