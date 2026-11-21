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

import org.apache.flink.connector.jdbc.core.database.dialect.JdbcDialect;
import org.apache.flink.connector.jdbc.core.database.dialect.JdbcDialectConverter;
import org.apache.flink.connector.jdbc.gaussdb.database.dialect.GaussdbDialectConverter;
import org.apache.flink.connector.jdbc.gaussdb.table.GaussdbWrapperRowData;
import org.apache.flink.connector.jdbc.internal.executor.JdbcBatchStatementExecutor;
import org.apache.flink.connector.jdbc.internal.options.JdbcDmlOptions;
import org.apache.flink.connector.jdbc.statement.FieldNamedPreparedStatement;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.types.RowKind;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Ordered partial updates: NULL means leave the column unchanged, not replace the row. */
public final class GaussdbOrderedStatementExecutor implements JdbcBatchStatementExecutor<RowData> {
    private final JdbcDialect dialect;
    private final String tableName;
    private final String[] fieldNames;
    private final String[] keyFields;
    private final RowData.FieldGetter[] getters;
    private final List<PendingStatement> buffer = new ArrayList<>();
    private Connection connection;
    private final JdbcDialectConverter converter;

    public GaussdbOrderedStatementExecutor(JdbcDmlOptions options, LogicalType[] fieldTypes) {
        dialect = options.getDialect();
        tableName = options.getTableName();
        fieldNames = options.getFieldNames();
        keyFields = options.getKeyFields().get();
        converter = dialect.getRowConverter(RowType.of(fieldTypes));
        ((GaussdbDialectConverter) converter).setWriteContext(tableName, fieldNames, "ORDERED_UPSERT_OR_DELETE");
        getters = new RowData.FieldGetter[fieldTypes.length];
        for (int i = 0; i < getters.length; i++) {
            getters[i] = RowData.createFieldGetter(fieldTypes[i], i);
        }
    }

    @Override
    public void prepareStatements(Connection connection) {
        this.connection = connection;
    }

    @Override
    public void addToBatch(RowData row) throws SQLException {
        boolean delete =
                row.getRowKind() == RowKind.DELETE || row.getRowKind() == RowKind.UPDATE_BEFORE;
        if (!delete
                && row.getRowKind() != RowKind.INSERT
                && row.getRowKind() != RowKind.UPDATE_AFTER) {
            throw new IllegalArgumentException("Unsupported row kind: " + row.getRowKind());
        }
        List<String> columns = new ArrayList<>();
        List<Integer> indexes = new ArrayList<>();
        GenericRowData snapshot = new GenericRowData(row.getArity());
        snapshot.setRowKind(row.getRowKind());
        for (int i = 0; i < fieldNames.length; i++) {
            try {
                if (delete ? Arrays.asList(keyFields).contains(fieldNames[i]) : !row.isNullAt(i)) {
                    columns.add(fieldNames[i]);
                    indexes.add(i);
                    Object value = getters[i].getFieldOrNull(row);
                    // Snapshot mutable binary values before the source reuses its RowData.
                    snapshot.setField(i, value instanceof byte[] ? ((byte[]) value).clone() : value);
                }
            } catch (RuntimeException failure) {
                throw ((GaussdbDialectConverter) converter).fieldFailure(
                        row, i, -1, "EXTRACT", failure);
            }
        }
        String[] names = columns.toArray(new String[0]);
        String sql =
                delete
                        ? dialect.getDeleteStatement(tableName, names)
                        : upsertSql(dialect, tableName, names, keyFields);
        buffer.add(new PendingStatement(sql, names,
                new GaussdbWrapperRowData(snapshot, indexes.toArray(new Integer[0]))));
    }

    public static String upsertSql(
            JdbcDialect dialect, String table, String[] columns, String[] keys) {
        if (Arrays.asList(keys).containsAll(Arrays.asList(columns))) {
            return dialect.getInsertIntoStatement(table, columns) + " ON DUPLICATE KEY UPDATE NOTHING";
        }
        return dialect.getUpsertStatement(table, columns, keys).get();
    }

    @Override
    public void executeBatch() throws SQLException {
        // Keep the whole buffer until success so a failed JDBC batch can be replayed.
        int start = 0;
        while (start < buffer.size()) {
            PendingStatement first = buffer.get(start);
            int end = start + 1;
            while (end < buffer.size()
                    && first.sql.equals(buffer.get(end).sql)
                    && Arrays.equals(first.columns, buffer.get(end).columns)) {
                end++;
            }
            FieldNamedPreparedStatement statement =
                    FieldNamedPreparedStatement.prepareStatement(
                            connection, first.sql, first.columns);
            try {
                for (int i = start; i < end; i++) {
                    converter.toExternal(buffer.get(i).row, statement);
                    statement.addBatch();
                }
                statement.executeBatch();
            } finally {
                statement.close();
            }
            start = end;
        }
        buffer.clear();
    }

    @Override
    public void closeStatements() {
        // Reconnection must not discard pending records before retrying executeBatch().
        connection = null;
    }

    private static final class PendingStatement {
        private final String sql;
        private final String[] columns;
        private final RowData row;

        private PendingStatement(String sql, String[] columns, RowData row) {
            this.sql = sql;
            this.columns = columns;
            this.row = row;
        }
    }
}
