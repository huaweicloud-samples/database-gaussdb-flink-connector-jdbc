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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ververica.cdc.connectors.gaussdb.TestConfig;
import com.ververica.cdc.connectors.gaussdb.internal.CommittedBatch;
import com.ververica.cdc.connectors.gaussdb.internal.TransactionDeserializer;
import com.ververica.cdc.connectors.gaussdb.internal.snapshot.SnapshotBackfillBuffer;
import com.ververica.cdc.connectors.gaussdb.internal.snapshot.SnapshotTable;
import com.ververica.cdc.connectors.gaussdb.internal.wal.HcsMultiPrimaryProtocolTest.Session;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import com.ververica.cdc.debezium.table.RowDataDebeziumDeserializeSchema;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** 507 CopyDual frames through the connector and the official CDC 2.3 serializers. */
public class HcsWalJsonTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String COMMIT = "0/64,0/2,0/2000";
    private static final String INSERT =
            "{\"table_name\":\"public.t\",\"op_type\":\"INSERT\","
                    + "\"columns_name\":[\"id\",\"name\",\"price\",\"stock\"],"
                    + "\"columns_type\":[\"integer\",\"text\",\"numeric\",\"integer\"],"
                    + "\"columns_val\":";

    private static String insert(int id, String nameJson) {
        return INSERT + "[\"" + id + "\"," + nameJson + ",\"1.00\",\"1\"]}";
    }

    /** Replay the same 507 frames on a fresh stream for each checkpoint harness run. */
    public static List<WalChange> decodeUpdates(String start, String commit) throws Exception {
        Session session = new Session(start);
        WalReplicationStream wal = session.connector();
        session.packet("0/65,0/1,0/1010", "BEGIN CSN: 101");
        String prefix = INSERT.replace("INSERT", "UPDATE");
        String oldKey =
                "\"old_keys_name\":[\"id\"],\"old_keys_type\":[\"integer\"],"
                        + "\"old_keys_val\":[\"911\"]}";
        session.packet(
                "0/65,0/1,0/1020",
                prefix + "[\"911\",\"'upd \\\"x\\\" 😀,comma'\",\"1.00\",\"1\"]," + oldKey);
        session.packet(
                "0/65,0/1,0/1030",
                prefix + "[\"911\",\"'O''Connor, it''''s'\",\"2.00\",\"2\"]," + oldKey);
        session.packet(commit, "COMMIT XID: 2");
        return wal.readChanges(100);
    }

    private static SourceRecord transaction(String... events) throws Exception {
        Session session = new Session(ReplicationPosition.MULTI_PRIMARY_START);
        WalReplicationStream wal = session.connector();
        session.packet("0/64,0/2,0/1000", "BEGIN CSN: 100");
        for (int i = 0; i < events.length; i++)
            session.packet("0/64,0/2,0/" + (1010 + i), events[i]);
        session.packet(COMMIT, "COMMIT XID: 1");
        List<WalChange> changes = wal.readChanges(100);
        assertThat(changes).hasSize(events.length);
        assertThat(wal.getLastLsn()).isEqualTo(COMMIT);
        assertThat(session.applied()).containsExactly(0, 0, 0);
        assertThat(session.flushed()).containsExactly(0, 0, 0);
        return CommittedBatch.create(TestConfig.config(), changes, COMMIT);
    }

    private static <T> Collector<T> collector(List<T> rows) {
        return new Collector<T>() {
            public void collect(T value) {
                rows.add(value);
            }

            public void close() {}
        };
    }

    private static List<JsonNode> jsonRows(SourceRecord batch) throws Exception {
        List<String> encoded = new ArrayList<>();
        new TransactionDeserializer<>(
                        new JsonDebeziumDeserializationSchema(), Collections.emptyList())
                .deserialize(batch, collector(encoded));
        List<JsonNode> result = new ArrayList<>();
        for (String row : encoded) result.add(JSON.readTree(row));
        return result;
    }

    @Test
    void quotedUnicodeRoundTripsWithoutDoubleEscaping() throws Exception {
        SourceRecord batch =
                transaction(
                        insert(1, "\"'李四😀\\\"quote\\\"'\""),
                        insert(2, "\"'\\u674e\\u56db\\uD83D\\uDE00\\u0022quote\\u0022'\""));
        List<JsonNode> rows = jsonRows(batch);
        assertThat(rows).hasSize(2);
        for (JsonNode row : rows)
            assertThat(row.at("/after/name").textValue()).isEqualTo("李四😀\"quote\"");
    }

    @Test
    void sqlDoubledQuotesAreDecodedOnceOnlyInsideSqlLiterals() throws Exception {
        List<JsonNode> rows =
                jsonRows(
                        transaction(
                                insert(1, "\"'O''Brien'\""),
                                insert(2, "\"'it''''s'\""),
                                insert(3, "\"'a''b''c'\""),
                                insert(4, "\"''''\""),
                                insert(5, "\"'''quoted'''\""),
                                insert(6, "\"O''Brien\""),
                                insert(7, "\"'a\\u0027\\u0027b,\\\"c\\\"😀\\\\d\\n'\"")));
        assertThat(rows)
                .extracting(row -> row.at("/after/name").textValue())
                .containsExactly(
                        "O'Brien",
                        "it''s",
                        "a'b'c",
                        "'",
                        "'quoted'",
                        "O''Brien",
                        "a'b,\"c\"😀\\d\n");
    }

    @Test
    void reportedCommaRowKeepsItsIntegerStock() throws Exception {
        JsonNode after = jsonRows(transaction(insert(911, "\"comma,inside\""))).get(0).get("after");
        assertThat(after.get("name").textValue()).isEqualTo("comma,inside");
        assertThat(after.get("stock").intValue()).isEqualTo(1);
    }

    @Test
    void commaDoesNotShiftPriceIntoStockOrBlockFollowingRows() throws Exception {
        String[] names = {
            "ascii",
            "comma,inside",
            "O'Brien, it''s",
            "C:\\path\\file",
            "one\ntwo",
            "全角，逗号",
            "李四😀\"quote\"",
            "],}{[",
            "a\tb\r\nc",
            "\\n\\u0041",
            "  a,]\"\\😀\n  "
        };
        String[] events = new String[names.length];
        for (int i = 0; i < names.length; i++)
            events[i] =
                    insert(
                            910 + i,
                            JSON.writeValueAsString("'" + names[i].replace("'", "''") + "'"));
        SourceRecord batch = transaction(events);
        List<JsonNode> rows = jsonRows(batch);
        assertThat(rows).hasSize(names.length);
        RowType type =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("id", DataTypes.INT()),
                                        DataTypes.FIELD("name", DataTypes.STRING()),
                                        DataTypes.FIELD("price", DataTypes.DECIMAL(10, 2)),
                                        DataTypes.FIELD("stock", DataTypes.INT()))
                                .getLogicalType();
        List<RowData> typed = new ArrayList<>();
        new TransactionDeserializer<>(
                        RowDataDebeziumDeserializeSchema.newBuilder()
                                .setPhysicalRowType(type)
                                .setResultTypeInfo(InternalTypeInfo.of(type))
                                .build(),
                        type.getFieldNames())
                .deserialize(batch, collector(typed));
        assertThat(typed).hasSize(names.length);
        for (int i = 0; i < names.length; i++) {
            JsonNode after = rows.get(i).get("after");
            assertThat(after.get("id").intValue()).isEqualTo(910 + i);
            assertThat(after.get("name").textValue()).isEqualTo(names[i]);
            assertThat(after.get("price").textValue()).isEqualTo("1.00");
            assertThat(after.get("stock").intValue()).isEqualTo(1);
            assertThat(typed.get(i).getInt(0)).isEqualTo(910 + i);
            assertThat(typed.get(i).getString(1).toString()).isEqualTo(names[i]);
            assertThat(typed.get(i).getDecimal(2, 10, 2).toBigDecimal())
                    .isEqualByComparingTo("1.00");
            assertThat(typed.get(i).getInt(3)).isEqualTo(1);
        }
    }

    @Test
    void updateAndDeleteDecodeOldKeysIndependently() throws Exception {
        String old =
                "\"old_keys_name\":[\"id\",\"name\"],\"old_keys_type\":[\"integer\",\"text\"],"
                        + "\"old_keys_val\":[\"911\",\"'old''s,\\\"name\\\"]'\"]";
        String update =
                "{\"table_name\":\"public.t\",\"op_type\":\"UPDATE\","
                        + old
                        + ",\"columns_name\":[\"id\",\"name\"],\"columns_type\":[\"integer\",\"text\"],"
                        + "\"columns_val\":[911,\"'new''s,\\\\name\\n'\"]}";
        String delete = "{\"table_name\":\"public.t\",\"op_type\":\"DELETE\"," + old + "}";
        List<JsonNode> rows = jsonRows(transaction(update, delete));
        assertThat(rows).hasSize(2);
        for (JsonNode row : rows)
            assertThat(row.at("/before/name").textValue()).isEqualTo("old's,\"name\"]");
        assertThat(rows.get(0).at("/after/name").textValue()).isEqualTo("new's,\\name\n");
        assertThat(rows.get(1).get("after").isNull()).isTrue();
    }

    @Test
    void nullSentinelIsRecognizedBeforeRemovingSqlQuotes() throws Exception {
        List<JsonNode> rows =
                jsonRows(
                        transaction(
                                insert(1, "null"),
                                insert(2, "\"null\""),
                                insert(3, "\"'null'\""),
                                insert(4, "\"''\""),
                                insert(5, "\"'NULL'\"")));
        assertThat(rows.get(0).at("/after/name").isNull()).isTrue();
        assertThat(rows.get(1).at("/after/name").isNull()).isTrue();
        assertThat(rows.get(2).at("/after/name").textValue()).isEqualTo("null");
        assertThat(rows.get(3).at("/after/name").textValue()).isEmpty();
        assertThat(rows.get(4).at("/after/name").textValue()).isEqualTo("NULL");
    }

    @Test
    void diskBackfillPreservesEscapesWithoutDecodingJdbcTextAgain() throws Exception {
        Map<String, Integer> types = new LinkedHashMap<>();
        types.put("id", 23);
        types.put("name", 25);
        types.put("price", 1700);
        types.put("stock", 23);
        SnapshotTable table =
                new SnapshotTable("public", "t", types, Collections.singletonList("id"));
        String original = "'jdbc''s,\\n'", updated = "李四😀\"quote\",O''Brien]\\n\n";
        try (SnapshotBackfillBuffer buffer =
                new SnapshotBackfillBuffer(TestConfig.config(), Collections.singletonList(table))) {
            for (int id : new int[] {910, 911}) {
                buffer.addSnapshotRow(
                        WalChange.insert(
                                COMMIT,
                                1,
                                "public",
                                "t",
                                java.util.Arrays.asList(
                                        new WalChange.ColumnValue(
                                                "id", 23, String.valueOf(id), false),
                                        new WalChange.ColumnValue("name", 25, original, false),
                                        new WalChange.ColumnValue("price", 1700, "1.00", false),
                                        new WalChange.ColumnValue("stock", 23, "1", false))));
            }
            String update =
                    insert(911, JSON.writeValueAsString("'" + updated.replace("'", "''") + "'"))
                            .replace("INSERT", "UPDATE")
                            .replace(
                                    "]}",
                                    "],\"old_keys_name\":[\"id\"],\"old_keys_type\":[\"integer\"],\"old_keys_val\":[\"911\"]}");
            buffer.apply(WalJsonDecoder.decode(update, COMMIT, 2));
            buffer.seal();
            List<JsonNode> rows =
                    jsonRows(
                            CommittedBatch.snapshot(
                                    TestConfig.config(),
                                    buffer.drain(COMMIT, 10, 1048576),
                                    COMMIT));
            assertThat(rows).hasSize(2);
            Map<Integer, String> values = new LinkedHashMap<>();
            for (JsonNode row : rows) {
                assertThat(row.get("op").asText()).isEqualTo("r");
                values.put(row.at("/after/id").intValue(), row.at("/after/name").textValue());
            }
            assertThat(values).containsEntry(910, original).containsEntry(911, updated);
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "[1,\"secret\",1]}",
                "[1,\"secret\",1,1,1]}",
                "[1,\"secret\",1,1",
                "[1,\"secret\\q\",1,1]}",
                "[1,[\"secret\"],1,1]}",
                "[1,{\"secret\":0},1,1]}",
                "[1,\"secret\",1,1]} {}",
                "[1,\"secret\",1,1],\"columns_val\":[1,2,3,4]}",
                "null}",
                "\"secret\"}",
                "[1,\"secret\",1,1],\"op_type\":\"DELETE\"}"
            })
    void malformedChangeCannotPassCommitOrAdvanceFeedback(String badValues) throws Exception {
        Session session = new Session(ReplicationPosition.MULTI_PRIMARY_START);
        WalReplicationStream wal = session.connector();
        session.packet("0/64,0/2,0/1000", "BEGIN CSN: 100");
        session.packet("0/64,0/2,0/1010", insert(910, "\"good\""));
        session.packet("0/64,0/2,0/1020", INSERT + badValues);
        session.packet(COMMIT, "COMMIT XID: 1");
        assertThatThrownBy(() -> wal.readChanges(100))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("WAL JSON")
                .hasMessageNotContaining("secret");
        assertThat(wal.getLastLsn()).isEqualTo(ReplicationPosition.MULTI_PRIMARY_START);
        assertThatThrownBy(() -> wal.readChanges(100)).isInstanceOf(SQLException.class);
        assertThat(session.packets).hasSize(1);
        assertThat(session.applied()).containsExactly(0, 0, 0);
        assertThat(session.flushed()).containsExactly(0, 0, 0);
    }
}
