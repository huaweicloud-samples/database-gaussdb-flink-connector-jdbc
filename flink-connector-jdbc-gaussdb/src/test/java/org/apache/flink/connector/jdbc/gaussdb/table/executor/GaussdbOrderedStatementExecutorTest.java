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

package org.apache.flink.connector.jdbc.gaussdb.table.executor;

import org.apache.flink.connector.jdbc.gaussdb.database.dialect.GaussdbDialect;
import org.apache.flink.connector.jdbc.internal.options.JdbcDmlOptions;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.types.RowKind;

import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class GaussdbOrderedStatementExecutorTest {
    private final List<String> writes = new ArrayList<>();
    private final List<PreparedStatement> statements = new ArrayList<>();
    private boolean failNext;

    private Connection connection() throws SQLException {
        Connection c = mock(Connection.class);
        when(c.prepareStatement(anyString()))
                .thenAnswer(
                        call -> {
                            String sql = call.getArgument(0);
                            PreparedStatement ps = mock(PreparedStatement.class);
                            statements.add(ps);
                            TreeMap<Integer, Object> values = new TreeMap<>();
                            List<String> batch = new ArrayList<>();
                            doAnswer(
                                            x -> {
                                                values.put(x.getArgument(0), x.getArgument(1));
                                                return null;
                                            })
                                    .when(ps)
                                    .setObject(anyInt(), any());
                            doAnswer(
                                            x -> {
                                                batch.add(sql + " " + values);
                                                return null;
                                            })
                                    .when(ps)
                                    .addBatch();
                            when(ps.executeBatch())
                                    .thenAnswer(
                                            x -> {
                                                if (failNext) {
                                                    failNext = false;
                                                    throw new SQLException("injected");
                                                }
                                                writes.addAll(batch);
                                                return new int[batch.size()];
                                            });
                            return ps;
                        });
        return c;
    }

    private GaussdbOrderedStatementExecutor executor() {
        return new GaussdbOrderedStatementExecutor(
                JdbcDmlOptions.builder()
                        .withTableName("t")
                        .withFieldNames(new String[] {"id", "a", "b"})
                        .withKeyFields(new String[] {"id"})
                        .withDialect(new GaussdbDialect())
                        .build(),
                new LogicalType[] {new IntType(), new IntType(), new IntType()});
    }

    @Test
    void preservesPartialUpdatesAndColumnSetOrder() throws Exception {
        GaussdbOrderedStatementExecutor e = executor();
        e.prepareStatements(connection());
        e.addToBatch(GenericRowData.ofKind(RowKind.UPDATE_AFTER, 1, 10, null));
        e.addToBatch(GenericRowData.ofKind(RowKind.UPDATE_AFTER, 1, null, 20));
        e.addToBatch(GenericRowData.ofKind(RowKind.UPDATE_AFTER, 1, 30, null));
        e.executeBatch();
        assertThat(writes).hasSize(3);
        assertThat(writes.get(0)).contains("(id, a)", "{1=1, 2=10}");
        assertThat(writes.get(1)).contains("(id, b)", "{1=1, 2=20}");
        assertThat(writes.get(2)).contains("(id, a)", "{1=1, 2=30}");
    }

    @Test
    void preservesDeleteAndReinsertBoundary() throws Exception {
        GaussdbOrderedStatementExecutor e = executor();
        e.prepareStatements(connection());
        e.addToBatch(GenericRowData.ofKind(RowKind.UPDATE_AFTER, 1, 10, null));
        e.addToBatch(GenericRowData.ofKind(RowKind.DELETE, 1, null, null));
        e.addToBatch(GenericRowData.ofKind(RowKind.INSERT, 1, null, 20));
        e.executeBatch();
        assertThat(writes).hasSize(3);
        assertThat(writes.get(0)).startsWith("INSERT");
        assertThat(writes.get(1)).startsWith("DELETE");
        assertThat(writes.get(2)).contains("(id, b)");
    }

    @Test
    void snapshotsReusedRowAndBatchesAdjacentSql() throws Exception {
        GaussdbOrderedStatementExecutor e = executor();
        e.prepareStatements(connection());
        GenericRowData row = GenericRowData.of(1, 10, null);
        e.addToBatch(row);
        row.setField(1, 30);
        e.addToBatch(row);
        row.setField(1, 99);
        e.executeBatch();
        assertThat(writes).hasSize(2);
        assertThat(writes.get(0)).contains("2=10");
        assertThat(writes.get(1)).contains("2=30");
        assertThat(statements).hasSize(1);
        verify(statements.get(0)).close();
        e.executeBatch();
        assertThat(writes).hasSize(2);
    }

    @Test
    void retriesAfterFailureAndReconnection() throws Exception {
        GaussdbOrderedStatementExecutor e = executor();
        e.prepareStatements(connection());
        e.addToBatch(GenericRowData.of(1, 10, null));
        failNext = true;
        assertThatThrownBy(e::executeBatch).isInstanceOf(SQLException.class);
        verify(statements.get(0)).close();
        e.closeStatements();
        e.prepareStatements(connection());
        e.executeBatch();
        assertThat(writes).hasSize(1);
        e.executeBatch();
        assertThat(writes).hasSize(1);
    }

    @Test
    void updateBeforeThenAfterRetainsOrder() throws Exception {
        GaussdbOrderedStatementExecutor e = executor();
        e.prepareStatements(connection());
        e.addToBatch(GenericRowData.ofKind(RowKind.UPDATE_BEFORE, 1, 10, 20));
        e.addToBatch(GenericRowData.ofKind(RowKind.UPDATE_AFTER, 1, 30, 40));
        e.executeBatch();
        assertThat(writes.get(0)).startsWith("DELETE");
        assertThat(writes.get(1)).startsWith("INSERT");
    }
}
