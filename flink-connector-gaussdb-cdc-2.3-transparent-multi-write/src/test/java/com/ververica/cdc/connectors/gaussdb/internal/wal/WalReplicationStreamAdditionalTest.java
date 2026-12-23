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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Additional tests for {@link WalReplicationStream} to improve coverage. */
class WalReplicationStreamAdditionalTest {

    private Connection connection;

    @BeforeEach
    void setUp() {
        connection = mock(Connection.class);
    }

    private WalReplicationStream createStream(int parallelDecodeNum) {
        return new WalReplicationStream(
                connection,
                "jdbc:gaussdb://localhost:8000/test",
                "root",
                "pass",
                "test_slot",
                "mppdb_decoding",
                parallelDecodeNum,
                "b",
                false,
                1000);
    }

    // ---- buildReplicationUrl tests ----

    @Test
    void testBuildReplicationUrlWithoutParams() throws Exception {
        WalReplicationStream stream = createStream(1);
        Method method =
                WalReplicationStream.class.getDeclaredMethod("buildReplicationUrl", String.class);
        method.setAccessible(true);

        String result =
                (String)
                        method.invoke(
                                stream, "jdbc:gaussdb://localhost:8000/test?compatibleMode=mysql");
        assertThat(result).contains("replication=database");
        assertThat(result).contains("preferQueryMode=simple");
        assertThat(result).contains("assumeMinServerVersion=9.4");
        assertThat(result).contains("compatibleMode=mysql");
    }

    @Test
    void testBuildReplicationUrlWithoutQuestionMark() throws Exception {
        WalReplicationStream stream = createStream(1);
        Method method =
                WalReplicationStream.class.getDeclaredMethod("buildReplicationUrl", String.class);
        method.setAccessible(true);

        String result = (String) method.invoke(stream, "jdbc:gaussdb://localhost:8000/test");
        assertThat(result).contains("replication=database");
        assertThat(result).contains("preferQueryMode=simple");
    }

    @Test
    void testBuildReplicationUrlWithExistingReplicationParam() throws Exception {
        WalReplicationStream stream = createStream(1);
        Method method =
                WalReplicationStream.class.getDeclaredMethod("buildReplicationUrl", String.class);
        method.setAccessible(true);

        String result =
                (String)
                        method.invoke(
                                stream,
                                "jdbc:gaussdb://localhost:8000/test?replication=database&compatibleMode=mysql");
        // Should not duplicate replication param
        assertThat(result).contains("replication=database");
        assertThat(result).contains("preferQueryMode=simple");
    }

    @Test
    void testBuildReplicationUrlWithAllExistingParams() throws Exception {
        WalReplicationStream stream = createStream(1);
        Method method =
                WalReplicationStream.class.getDeclaredMethod("buildReplicationUrl", String.class);
        method.setAccessible(true);

        String result =
                (String)
                        method.invoke(
                                stream,
                                "jdbc:gaussdb://localhost:8000/test?replication=database&preferQueryMode=simple&assumeMinServerVersion=9.4");
        // Should not duplicate any params
        assertThat(result).contains("replication=database");
        assertThat(result).contains("preferQueryMode=simple");
        assertThat(result).contains("assumeMinServerVersion=9.4");
    }

    // ---- parseJsonBatch tests ----

    @Test
    void testParseJsonBatchWithValidJson() throws Exception {
        WalReplicationStream stream = createStream(1);
        setField(stream, "lastLsn", "0/1");
        Method method =
                WalReplicationStream.class.getDeclaredMethod("parseJsonBatch", byte[].class);
        method.setAccessible(true);

        String json =
                "{\"table_name\":\"public.test\",\"op_type\":\"INSERT\","
                        + "\"columns_name\":[\"id\"],\"columns_type\":[\"integer\"],"
                        + "\"columns_val\":[\"1\"],"
                        + "\"old_keys_name\":[],\"old_keys_type\":[],\"old_keys_val\":[]}";
        byte[] data = json.getBytes(java.nio.charset.StandardCharsets.UTF_8);

        @SuppressWarnings("unchecked")
        List<WalChange> changes = (List<WalChange>) method.invoke(stream, (Object) data);
        assertThat(changes).hasSize(1);
        assertThat(changes.get(0).getType()).isEqualTo(WalChange.ChangeType.INSERT);
    }

    @Test
    void testParseJsonBatchWithMultipleJsonObjects() throws Exception {
        WalReplicationStream stream = createStream(1);
        setField(stream, "lastLsn", "0/1");
        Method method =
                WalReplicationStream.class.getDeclaredMethod("parseJsonBatch", byte[].class);
        method.setAccessible(true);

        String json =
                "header{\"table_name\":\"public.t1\",\"op_type\":\"INSERT\","
                        + "\"columns_name\":[\"id\"],\"columns_type\":[\"integer\"],"
                        + "\"columns_val\":[\"1\"],"
                        + "\"old_keys_name\":[],\"old_keys_type\":[],\"old_keys_val\":[]}"
                        + "separator{\"table_name\":\"public.t2\",\"op_type\":\"DELETE\","
                        + "\"columns_name\":[\"id\"],\"columns_type\":[\"integer\"],"
                        + "\"columns_val\":[\"5\"],"
                        + "\"old_keys_name\":[\"id\"],\"old_keys_type\":[\"integer\"],"
                        + "\"old_keys_val\":[\"5\"]}";
        byte[] data = json.getBytes(java.nio.charset.StandardCharsets.UTF_8);

        @SuppressWarnings("unchecked")
        List<WalChange> changes = (List<WalChange>) method.invoke(stream, (Object) data);
        assertThat(changes).hasSize(2);
    }

    @Test
    void testParseJsonBatchWithEmptyData() throws Exception {
        WalReplicationStream stream = createStream(1);
        Method method =
                WalReplicationStream.class.getDeclaredMethod("parseJsonBatch", byte[].class);
        method.setAccessible(true);

        @SuppressWarnings("unchecked")
        List<WalChange> changes = (List<WalChange>) method.invoke(stream, (Object) new byte[0]);
        assertThat(changes).isEmpty();
    }

    @Test
    void testParseJsonBatchWithNoJsonBraces() throws Exception {
        WalReplicationStream stream = createStream(1);
        Method method =
                WalReplicationStream.class.getDeclaredMethod("parseJsonBatch", byte[].class);
        method.setAccessible(true);

        byte[] data = "no json here".getBytes(java.nio.charset.StandardCharsets.UTF_8);

        @SuppressWarnings("unchecked")
        List<WalChange> changes = (List<WalChange>) method.invoke(stream, (Object) data);
        assertThat(changes).isEmpty();
    }

    @Test
    void testParseJsonBatchWithUnclosedBrace() throws Exception {
        WalReplicationStream stream = createStream(1);
        setField(stream, "lastLsn", "0/1");
        Method method =
                WalReplicationStream.class.getDeclaredMethod("parseJsonBatch", byte[].class);
        method.setAccessible(true);

        byte[] data = "{\"unclosed".getBytes(java.nio.charset.StandardCharsets.UTF_8);

        assertThatThrownBy(() -> method.invoke(stream, (Object) data))
                .hasCauseInstanceOf(SQLException.class);
    }

    // ---- advanceSlot tests ----

    @Test
    void testAdvanceSlotWithNullLsn() throws Exception {
        WalReplicationStream stream = createStream(1);
        setField(stream, "lastLsn", null);
        Method method = WalReplicationStream.class.getDeclaredMethod("advanceSlot");
        method.setAccessible(true);

        method.invoke(stream);
        // Should return immediately without SQL
        verify(connection, never()).prepareStatement(anyString());
    }

    @Test
    void testAdvanceSlotWithGaussdbFunction() throws Exception {
        PreparedStatement advanceStmt = mock(PreparedStatement.class);
        when(connection.prepareStatement("SELECT pg_replication_slot_advance(?, ?)"))
                .thenReturn(advanceStmt);

        WalReplicationStream stream = createStream(1);
        setField(stream, "lastLsn", "0/15A3B");
        Method method = WalReplicationStream.class.getDeclaredMethod("advanceSlot");
        method.setAccessible(true);

        method.invoke(stream);
        verify(advanceStmt).setString(1, "test_slot");
        verify(advanceStmt).setString(2, "0/15A3B");
        verify(advanceStmt).execute();
    }

    @Test
    void testAdvanceSlotFallsBackToPostgresFunction() throws Exception {
        PreparedStatement gaussdbStmt = mock(PreparedStatement.class);
        when(gaussdbStmt.execute()).thenThrow(new SQLException("function not found"));
        when(connection.prepareStatement("SELECT pg_replication_slot_advance(?, ?)"))
                .thenReturn(gaussdbStmt);

        PreparedStatement postgresStmt = mock(PreparedStatement.class);
        when(connection.prepareStatement("SELECT pg_logical_slot_advance(?, ?)"))
                .thenReturn(postgresStmt);

        WalReplicationStream stream = createStream(1);
        setField(stream, "lastLsn", "0/15A3B");
        Method method = WalReplicationStream.class.getDeclaredMethod("advanceSlot");
        method.setAccessible(true);

        method.invoke(stream);
        verify(postgresStmt).execute();
    }

    @Test
    void testAdvanceSlotAllFunctionsFail() throws Exception {
        PreparedStatement gaussdbStmt = mock(PreparedStatement.class);
        when(gaussdbStmt.execute()).thenThrow(new SQLException("not found"));
        when(connection.prepareStatement("SELECT pg_replication_slot_advance(?, ?)"))
                .thenReturn(gaussdbStmt);

        PreparedStatement postgresStmt = mock(PreparedStatement.class);
        when(postgresStmt.execute()).thenThrow(new SQLException("not found"));
        when(connection.prepareStatement("SELECT pg_logical_slot_advance(?, ?)"))
                .thenReturn(postgresStmt);

        WalReplicationStream stream = createStream(1);
        setField(stream, "lastLsn", "0/15A3B");
        Method method = WalReplicationStream.class.getDeclaredMethod("advanceSlot");
        method.setAccessible(true);

        assertThatThrownBy(() -> method.invoke(stream))
                .hasCauseInstanceOf(SQLException.class)
                .hasRootCauseMessage("not found");
    }

    @Test
    void testFailedCheckpointAcknowledgeRetainsSqlPeekPrefix() throws Exception {
        PreparedStatement gaussdbStmt = mock(PreparedStatement.class);
        when(gaussdbStmt.execute()).thenThrow(new SQLException("not found"));
        when(connection.prepareStatement("SELECT pg_replication_slot_advance(?, ?)"))
                .thenReturn(gaussdbStmt);
        PreparedStatement postgresStmt = mock(PreparedStatement.class);
        when(postgresStmt.execute()).thenThrow(new SQLException("not found"));
        when(connection.prepareStatement("SELECT pg_logical_slot_advance(?, ?)"))
                .thenReturn(postgresStmt);

        WalReplicationStream stream = createStream(1);
        Field pendingField = WalReplicationStream.class.getDeclaredField("sqlUnacknowledgedLsns");
        pendingField.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<String> pending = (List<String>) pendingField.get(stream);
        pending.add("0/15A3B");

        assertThatThrownBy(() -> stream.acknowledgeLsn("0/15A3B")).isInstanceOf(SQLException.class);
        assertThat(pending).containsExactly("0/15A3B");
    }

    // ---- getCurrentLsn tests ----

    @Test
    void testGetCurrentLsnWithGaussdbFunction() throws Exception {
        PreparedStatement lsnStmt = mock(PreparedStatement.class);
        ResultSet lsnRs = mock(ResultSet.class);
        when(lsnRs.next()).thenReturn(true);
        when(lsnRs.getString(1)).thenReturn("0/1A2B3C");
        when(lsnStmt.executeQuery()).thenReturn(lsnRs);
        when(connection.prepareStatement("SELECT pg_current_xlog_location()")).thenReturn(lsnStmt);

        WalReplicationStream stream = createStream(1);
        Method method = WalReplicationStream.class.getDeclaredMethod("getCurrentLsn");
        method.setAccessible(true);

        String result = (String) method.invoke(stream);
        assertThat(result).isEqualTo("0/1A2B3C");
    }

    @Test
    void testGetCurrentLsnFallsBackToPostgresFunction() throws Exception {
        PreparedStatement gaussdbStmt = mock(PreparedStatement.class);
        when(gaussdbStmt.executeQuery()).thenThrow(new SQLException("not found"));
        when(connection.prepareStatement("SELECT pg_current_xlog_location()"))
                .thenReturn(gaussdbStmt);

        PreparedStatement postgresStmt = mock(PreparedStatement.class);
        ResultSet postgresRs = mock(ResultSet.class);
        when(postgresRs.next()).thenReturn(true);
        when(postgresRs.getString(1)).thenReturn("0/1A2B3C");
        when(postgresStmt.executeQuery()).thenReturn(postgresRs);
        when(connection.prepareStatement("SELECT pg_current_wal_lsn()")).thenReturn(postgresStmt);

        WalReplicationStream stream = createStream(1);
        Method method = WalReplicationStream.class.getDeclaredMethod("getCurrentLsn");
        method.setAccessible(true);

        String result = (String) method.invoke(stream);
        assertThat(result).isEqualTo("0/1A2B3C");
    }

    @Test
    void testGetCurrentLsnReturnsNullResult() throws Exception {
        PreparedStatement lsnStmt = mock(PreparedStatement.class);
        ResultSet lsnRs = mock(ResultSet.class);
        when(lsnRs.next()).thenReturn(true);
        when(lsnRs.getString(1)).thenReturn(null);
        when(lsnStmt.executeQuery()).thenReturn(lsnRs);
        when(connection.prepareStatement("SELECT pg_current_xlog_location()")).thenReturn(lsnStmt);

        PreparedStatement fallbackStmt = mock(PreparedStatement.class);
        ResultSet fallbackRs = mock(ResultSet.class);
        when(fallbackRs.next()).thenReturn(false);
        when(fallbackStmt.executeQuery()).thenReturn(fallbackRs);
        when(connection.prepareStatement("SELECT pg_current_wal_lsn()")).thenReturn(fallbackStmt);

        WalReplicationStream stream = createStream(1);
        Method method = WalReplicationStream.class.getDeclaredMethod("getCurrentLsn");
        method.setAccessible(true);

        String result = (String) method.invoke(stream);
        assertThat(result).isEqualTo("0/0");
    }

    @Test
    void testGetCurrentLsnAllFunctionsFail() throws Exception {
        PreparedStatement gaussdbStmt = mock(PreparedStatement.class);
        when(gaussdbStmt.executeQuery()).thenThrow(new SQLException("not found"));
        when(connection.prepareStatement("SELECT pg_current_xlog_location()"))
                .thenReturn(gaussdbStmt);

        PreparedStatement postgresStmt = mock(PreparedStatement.class);
        when(postgresStmt.executeQuery()).thenThrow(new SQLException("not found"));
        when(connection.prepareStatement("SELECT pg_current_wal_lsn()")).thenReturn(postgresStmt);

        WalReplicationStream stream = createStream(1);
        Method method = WalReplicationStream.class.getDeclaredMethod("getCurrentLsn");
        method.setAccessible(true);

        String result = (String) method.invoke(stream);
        assertThat(result).isEqualTo("0/0");
    }

    // ---- close with replicationConnection ----

    @Test
    void testCloseWithReplicationConnection() throws Exception {
        WalReplicationStream stream = createStream(1);

        Connection replConnection = mock(Connection.class);
        setField(stream, "replicationConnection", replConnection);

        stream.close();
        verify(replConnection).close();
    }

    @Test
    void testCloseWithReplicationConnectionThrowing() throws Exception {
        WalReplicationStream stream = createStream(1);

        Connection replConnection = mock(Connection.class);
        org.mockito.Mockito.doThrow(new SQLException("connection error"))
                .when(replConnection)
                .close();
        setField(stream, "replicationConnection", replConnection);

        // Should not throw
        stream.close();
    }

    @Test
    void testCloseWithReplicationStreamThrowing() throws Exception {
        WalReplicationStream stream = createStream(1);

        Object mockStream = mock(Object.class);
        setField(stream, "replicationStream", mockStream);

        // close() uses reflection to call close() on the stream
        // The mock's close() doesn't throw by default
        stream.close();
        assertThat(stream.isRunning()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"table_name\"}",
                "{\"table_name\":",
                "{\"table_name\":[1,2,3],\"op_type\":\"INSERT\"}",
                "{\"table_name\":\"truncated",
                "{\"columns_val\"}",
                "{\"columns_val\":\"value\"}",
                "{\"columns_val\":[1,2",
                "{\"table_name\":\"public.t\",\"op_type\":\"INSERT\",\"columns_name\":[\"id\"]}",
                "{\"table_name\":\"public.t\",\"op_type\":\"INSERT\",\"columns_type\":[],\"columns_val\":[]}",
                "{\"table_name\":\"public.t\",\"op_type\":\"INSERT\",\"columns_name\":[\"id\"],\"columns_type\":[],\"columns_val\":[1]}",
                "{\"table_name\":\"public.t\",\"op_type\":\"DELETE\",\"old_keys_name\":[\"id\"],\"old_keys_type\":[\"integer\"],\"old_keys_val\":[]}",
                "{\"table_name\":\"public.t\",\"op_type\":\"INSERT\",\"columns_name\":[\"a\",\"a\"],\"columns_type\":[\"text\",\"text\"],\"columns_val\":[1,2]}",
                "{\"table_name\":\"public.t\",\"op_type\":\"INSERT\",\"columns_name\":[null],\"columns_type\":[\"text\"],\"columns_val\":[1]}",
                "{\"table_name\":\"public.t\",\"op_type\":\"INSERT\",\"columns_name\":[\"a\"],\"columns_type\":[\"text\"],\"columns_val\":[\"\\ud800\"]}"
            })
    void invalidJsonOrMissingColumnsFailClosed(String json) {
        assertThatThrownBy(() -> WalJsonDecoder.decode(json, "0/1", 1))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("WAL JSON");
    }

    @Test
    void escapedNamesAndScalarValuesSurviveBatchFraming() throws Exception {
        String event =
                "{\"table_name\":\"public.t\\\"1\",\"op_type\":\"INSERT\","
                        + "\"extra\":{\"op_type\":\"UPDATE\"},"
                        + "\"columns_val\":[\"'a}\\\"{,]'\",123456789123456789.00,true],"
                        + "\"columns_name\":[\"a\\\"b,c\",\"price\",\"flag\"],"
                        + "\"columns_type\":[\"text\",\"numeric\",\"boolean\"]}";
        List<WalChange> changes =
                WalJsonDecoder.decodeBatch("head" + event + "separator" + event, "0/1");
        assertThat(changes).hasSize(2);
        for (WalChange change : changes) {
            assertThat(change.getRawData()).isEqualTo(event);
            assertThat(change.getTable()).isEqualTo("t\"1");
            assertThat(change.getAfterColumns().get(0).getColumnName()).isEqualTo("a\"b,c");
            assertThat(change.getAfterColumns())
                    .extracting(WalChange.ColumnValue::getValue)
                    .containsExactly("a}\"{,]", "123456789123456789.00", "true");
        }
    }

    // ---- parseChangeData with COMMIT and CSN parsing ----

    @Test
    void testParseCommitWithInvalidCsn() throws Exception {
        WalReplicationStream stream = createStream(1);
        Method method =
                WalReplicationStream.class.getDeclaredMethod(
                        "parseChangeData", String.class, long.class, String.class);
        method.setAccessible(true);

        WalChange change =
                (WalChange) method.invoke(stream, "0/1", 100L, "COMMIT CSN not_a_number");
        assertThat(change.getType()).isEqualTo(WalChange.ChangeType.COMMIT);
    }

    @Test
    void testParseInsertWithoutSchema() throws Exception {
        WalReplicationStream stream = createStream(1);
        Method method =
                WalReplicationStream.class.getDeclaredMethod(
                        "parseChangeData", String.class, long.class, String.class);
        method.setAccessible(true);

        WalChange change =
                (WalChange) method.invoke(stream, "0/1", 100L, "INSERT: mytable [id[integer]:1]");
        assertThat(change.getType()).isEqualTo(WalChange.ChangeType.INSERT);
        assertThat(change.getTable()).isEqualTo("mytable");
    }

    @Test
    void testParseInsertWithoutBrackets() throws Exception {
        WalReplicationStream stream = createStream(1);
        Method method =
                WalReplicationStream.class.getDeclaredMethod(
                        "parseChangeData", String.class, long.class, String.class);
        method.setAccessible(true);

        WalChange change = (WalChange) method.invoke(stream, "0/1", 100L, "INSERT: public.test");
        assertThat(change.getType()).isEqualTo(WalChange.ChangeType.INSERT);
    }

    // ---- mapTypeNameToOid additional types ----

    @Test
    void testMapTypeNameToOidAdditionalTypes() {
        assertThat(WalJsonDecoder.mapTypeNameToOid("int")).isEqualTo(23);
        assertThat(WalJsonDecoder.mapTypeNameToOid("int4")).isEqualTo(23);
        assertThat(WalJsonDecoder.mapTypeNameToOid("int8")).isEqualTo(20);
        assertThat(WalJsonDecoder.mapTypeNameToOid("int2")).isEqualTo(21);
        assertThat(WalJsonDecoder.mapTypeNameToOid("bool")).isEqualTo(16);
        assertThat(WalJsonDecoder.mapTypeNameToOid("float4")).isEqualTo(700);
        assertThat(WalJsonDecoder.mapTypeNameToOid("float8")).isEqualTo(701);
        assertThat(WalJsonDecoder.mapTypeNameToOid("decimal")).isEqualTo(1700);
        assertThat(WalJsonDecoder.mapTypeNameToOid("varchar")).isEqualTo(1043);
        assertThat(WalJsonDecoder.mapTypeNameToOid("char")).isEqualTo(1042);
        assertThat(WalJsonDecoder.mapTypeNameToOid("timestamp")).isEqualTo(1114);
        assertThat(WalJsonDecoder.mapTypeNameToOid("timestamptz")).isEqualTo(1184);
    }

    // ---- parseJsonChange with unknown op_type ----

    @Test
    void testParseJsonChangeWithUnknownOpType() throws Exception {
        WalReplicationStream stream = createStream(1);
        Method method =
                WalReplicationStream.class.getDeclaredMethod(
                        "parseChangeData", String.class, long.class, String.class);
        method.setAccessible(true);

        String json =
                "{\"table_name\":\"public.t1\",\"op_type\":\"TRUNCATE\","
                        + "\"columns_name\":[\"id\"],\"columns_type\":[\"integer\"],"
                        + "\"columns_val\":[\"1\"],"
                        + "\"old_keys_name\":[],\"old_keys_type\":[],\"old_keys_val\":[]}";
        WalChange change = (WalChange) method.invoke(stream, "0/1", 100, json);
        assertThat(change.getType()).isEqualTo(WalChange.ChangeType.UNKNOWN);
    }

    // ---- parseJsonChange with exception ----

    @Test
    void testParseJsonChangeWithMalformedJson() throws Exception {
        WalReplicationStream stream = createStream(1);
        Method method =
                WalReplicationStream.class.getDeclaredMethod(
                        "parseChangeData", String.class, long.class, String.class);
        method.setAccessible(true);

        assertThatThrownBy(() -> method.invoke(stream, "0/1", 100, "{invalid json}"))
                .hasCauseInstanceOf(SQLException.class);
    }

    // ---- readChangesFromSqlFunction with parallel decode ----

    @Test
    void testReadChangesFromSqlFunctionWithParallelDecode() throws Exception {
        PreparedStatement checkStmt = mock(PreparedStatement.class);
        ResultSet checkRs = mock(ResultSet.class);
        when(checkStmt.executeQuery()).thenReturn(checkRs);
        when(checkRs.next()).thenReturn(true);
        when(connection.prepareStatement(
                        "SELECT 1 FROM pg_get_replication_slots() WHERE slot_name = ?"))
                .thenReturn(checkStmt);

        PreparedStatement lsnStmt = mock(PreparedStatement.class);
        ResultSet lsnRs = mock(ResultSet.class);
        when(lsnRs.next()).thenReturn(true);
        when(lsnRs.getString(1)).thenReturn("0/1");
        when(lsnStmt.executeQuery()).thenReturn(lsnRs);
        when(connection.prepareStatement("SELECT pg_current_xlog_location()")).thenReturn(lsnStmt);

        PreparedStatement readStmt = mock(PreparedStatement.class);
        ResultSet readRs = mock(ResultSet.class);
        when(readRs.next()).thenReturn(false);
        when(readStmt.executeQuery()).thenReturn(readRs);
        when(connection.prepareStatement(
                        "SELECT location AS lsn, xid, data FROM pg_logical_slot_peek_changes(?, NULL, ?, 'include-xids', '1', 'parallel-decode-num', '4')"))
                .thenReturn(readStmt);

        WalReplicationStream stream =
                new WalReplicationStream(
                        connection,
                        "jdbc:gaussdb://localhost:8000/test",
                        "root",
                        "pass",
                        "test_slot",
                        "mppdb_decoding",
                        4,
                        "b",
                        false,
                        1000);
        stream.initialize();

        List<WalChange> changes = stream.readChanges(10);
        assertThat(changes).isEmpty();
    }

    // ---- Helper methods ----

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field field = WalReplicationStream.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }
}
