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

package org.apache.flink.connector.jdbc.gaussdb.database.dialect;

import org.apache.flink.annotation.Internal;
import org.apache.flink.connector.jdbc.core.database.dialect.AbstractDialectConverter;
import org.apache.flink.connector.jdbc.gaussdb.table.GaussdbWrapperRowData;
import org.apache.flink.connector.jdbc.statement.FieldNamedPreparedStatement;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeUtils;

import com.huawei.gaussdb.jdbc.util.PGbytea;
import com.huawei.gaussdb.jdbc.util.PGobject;

import java.lang.reflect.Array;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;

/**
 * Runtime converter that responsible to convert between JDBC object and Flink internal object for
 * GaussDB.
 *
 * <p>Notes: The source code is based on PostgresDialectConverter.
 */
@Internal
public class GaussdbDialectConverter extends AbstractDialectConverter {

    private static final long serialVersionUID = 1L;
    private final RowType diagnosticRowType;
    private String diagnosticTable = "<unknown>";
    private String[] diagnosticFields;
    private String diagnosticOperation = "WRITE";

    public void setWriteContext(String table, String[] fields, String operation) {
        diagnosticTable = table;
        diagnosticFields = fields.clone();
        diagnosticOperation = operation;
    }

    public SQLException fieldFailure(RowData row, int rowIndex, int parameterIndex,
            String stage, Exception cause) {
        String javaType = "<unavailable>";
        try {
            Object value = row instanceof GenericRowData
                    ? ((GenericRowData) row).getField(rowIndex)
                    : RowData.createFieldGetter(diagnosticRowType.getTypeAt(rowIndex), rowIndex)
                            .getFieldOrNull(row);
            javaType = value == null ? "null" : value.getClass().getName();
        } catch (RuntimeException ignored) {
            // Error reporting must not mask the original conversion failure.
        }
        String field = diagnosticFields == null
                ? diagnosticRowType.getFieldNames().get(rowIndex) : diagnosticFields[rowIndex];
        String message = "GaussDB JDBC field binding failed [table=" + diagnosticTable
                + ", operation=" + diagnosticOperation + ", rowKind=" + row.getRowKind()
                + ", field=" + field + ", fieldIndex=" + (rowIndex + 1)
                + ", parameterIndex=" + (parameterIndex < 0 ? "unknown" : Integer.toString(parameterIndex + 1))
                + ", flinkType=" + diagnosticRowType.getTypeAt(rowIndex).asSummaryString()
                + ", javaType=" + javaType + ", stage=" + stage
                + "]. Indexes are 1-based; field values omitted.";
        if (cause instanceof SQLException) {
            SQLException sql = (SQLException) cause;
            return new SQLException(message, sql.getSQLState(), sql.getErrorCode(), cause);
        }
        return new SQLException(message, cause);
    }


    protected GaussdbDialectConverter(RowType rowType) {
        super(rowType);
        diagnosticRowType = rowType;
    }

    @Override
    public JdbcDeserializationConverter createInternalConverter(LogicalType type) {
        LogicalTypeRoot root = type.getTypeRoot();

        if (root == LogicalTypeRoot.VARBINARY) {
            return val -> {
                if (val instanceof PGobject) {
                    return pgObjectBytes((PGobject) val);
                }
                return val;
            };
        }
        if (root == LogicalTypeRoot.ARRAY) {
            ArrayType arrayType = (ArrayType) type;
            return createGaussDBArrayConverter(arrayType);
        }

        return super.createInternalConverter(type);
    }

    private Object pgObjectBytes(PGobject val) throws SQLException {
        return PGbytea.toBytes(val.getValue().getBytes(StandardCharsets.US_ASCII));
    }

    @Override
    protected JdbcSerializationConverter createNullableExternalConverter(LogicalType type) {
        LogicalTypeRoot root = type.getTypeRoot();
        if (root == LogicalTypeRoot.ARRAY) {
            // note: Writing ARRAY type is not yet supported by GaussdbQL dialect now.
            return (val, rowIndex, stateIndex, statement) -> {
                throw new IllegalStateException(
                        String.format(
                                "Writing ARRAY type is not yet supported in JDBC:%s.",
                                converterName()));
            };
        } else {
            return super.createNullableExternalConverter(type);
        }
    }

    private JdbcDeserializationConverter createGaussDBArrayConverter(ArrayType arrayType) {
        final Class<?> elementClass =
                LogicalTypeUtils.toInternalConversionClass(arrayType.getElementType());
        final JdbcDeserializationConverter elementConverter =
                createNullableInternalConverter(arrayType.getElementType());
        return val -> {
            java.sql.Array pgArray = (java.sql.Array) val;
            Object[] in = (Object[]) pgArray.getArray();
            final Object[] array = (Object[]) Array.newInstance(elementClass, in.length);
            for (int i = 0; i < in.length; i++) {
                array[i] = elementConverter.deserialize(in[i]);
            }
            return new GenericArrayData(array);
        };
    }

    @Override
    public String converterName() {
        return "Gaussdb";
    }

    public static Object toJdbcObject(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof StringData) {
            return value.toString();
        }
        if (value instanceof TimestampData) {
            return ((TimestampData) value).toTimestamp();
        }
        if (value instanceof DecimalData) {
            return ((DecimalData) value).toBigDecimal();
        }
        return value;
    }

    @Override
    public FieldNamedPreparedStatement toExternal(
            RowData rowData, FieldNamedPreparedStatement statement) throws SQLException {
        GaussdbWrapperRowData gaussdbWrapperRowData = null;
        int fieldCount = rowData.getArity();
        if (rowData instanceof GaussdbWrapperRowData) {
            gaussdbWrapperRowData = (GaussdbWrapperRowData) rowData;
            rowData = gaussdbWrapperRowData.getRowData();
            fieldCount = gaussdbWrapperRowData.getArity();
        }
        for (int index = 0; index < fieldCount; index++) {
            Integer rowIndex = index;
            if (gaussdbWrapperRowData != null) {
                rowIndex = gaussdbWrapperRowData.getFieldIndex(index);
            }
            try {
                toExternalConverters[rowIndex].serialize(rowData, rowIndex, index, statement);
            } catch (SQLException | RuntimeException failure) {
                throw fieldFailure(rowData, rowIndex, index, "CONVERT_OR_BIND", failure);
            }
        }
        return statement;
    }
}
