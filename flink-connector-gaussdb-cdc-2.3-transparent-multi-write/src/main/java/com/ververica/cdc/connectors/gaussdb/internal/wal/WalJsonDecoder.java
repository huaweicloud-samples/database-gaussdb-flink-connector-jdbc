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

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import java.io.CharArrayReader;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** Decodes GaussDB JSON DML without interpreting punctuation inside a column as framing. */
final class WalJsonDecoder {
    private static final JsonFactory JSON =
            new JsonFactory()
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .disable(JsonParser.Feature.INCLUDE_SOURCE_IN_LOCATION);

    private WalJsonDecoder() {}

    // One object per HCS frame. Parser exceptions can contain raw column values.
    static WalChange decode(String data, String lsn, long xid) throws SQLException {
        try (JsonParser parser = JSON.createParser(data)) {
            WalChange change = readChange(parser, lsn, xid);
            if (parser.nextToken() != null) throw invalid("trailing data");
            change.setRawData(data);
            return change;
        } catch (IOException e) {
            throw invalid("invalid syntax or duplicate field at position " + lsn);
        }
    }

    // Legacy batched mode has non-JSON headers between objects. Let the parser locate END_OBJECT.
    static List<WalChange> decodeBatch(String content, String lsn) throws SQLException {
        List<WalChange> changes = new ArrayList<>();
        char[] chars = content.toCharArray();
        int start = content.indexOf('{');
        while (start >= 0) {
            try (JsonParser parser =
                    JSON.createParser(new CharArrayReader(chars, start, chars.length - start))) {
                WalChange change = readChange(parser, lsn, 0);
                int end = start + Math.toIntExact(parser.getCurrentLocation().getCharOffset());
                change.setRawData(content.substring(start, end));
                changes.add(change);
                start = content.indexOf('{', end);
            } catch (IOException e) {
                throw invalid("invalid batch syntax or duplicate field");
            }
        }
        return changes;
    }

    private static WalChange readChange(JsonParser parser, String lsn, long xid)
            throws IOException, SQLException {
        if (parser.nextToken() != JsonToken.START_OBJECT) throw invalid("expected object");
        String table = null, op = null;
        Image after = new Image(), before = new Image();
        while (parser.nextToken() != JsonToken.END_OBJECT) {
            if (parser.currentToken() != JsonToken.FIELD_NAME) throw invalid("expected field");
            String name = parser.currentName();
            parser.nextToken();
            switch (name) {
                case "table_name":
                    table = requiredText(parser, name);
                    break;
                case "op_type":
                    op = requiredText(parser, name);
                    break;
                case "columns_name":
                    after.names = array(parser, name, false);
                    break;
                case "columns_type":
                    after.types = array(parser, name, false);
                    break;
                case "columns_val":
                    after.values = array(parser, name, true);
                    break;
                case "old_keys_name":
                    before.names = array(parser, name, false);
                    break;
                case "old_keys_type":
                    before.types = array(parser, name, false);
                    break;
                case "old_keys_val":
                    before.values = array(parser, name, true);
                    break;
                default:
                    parser.skipChildren();
            }
        }
        if (table == null || op == null) throw invalid("missing table_name or op_type");
        WalChange change = new WalChange();
        change.setLsn(lsn);
        change.setXid(xid);
        int dot = table.lastIndexOf('.');
        if (dot == 0 || dot == table.length() - 1) throw invalid("invalid table_name");
        if (dot > 0) change.setSchema(table.substring(0, dot));
        change.setTable(table.substring(dot + 1));
        switch (op.toUpperCase(Locale.ROOT)) {
            case "INSERT":
                change.setType(WalChange.ChangeType.INSERT);
                change.setAfterColumns(after.columns("columns"));
                break;
            case "UPDATE":
                change.setType(WalChange.ChangeType.UPDATE);
                change.setAfterColumns(after.columns("columns"));
                change.setBeforeColumns(before.columns("old_keys"));
                break;
            case "DELETE":
                change.setType(WalChange.ChangeType.DELETE);
                change.setBeforeColumns(before.columns("old_keys"));
                break;
            default:
                change.setType(WalChange.ChangeType.UNKNOWN);
        }
        return change;
    }

    private static String requiredText(JsonParser parser, String field)
            throws IOException, SQLException {
        if (parser.currentToken() != JsonToken.VALUE_STRING || parser.getTextLength() == 0)
            throw invalid("expected non-empty string in " + field);
        return text(parser);
    }

    private static String text(JsonParser parser) throws IOException, SQLException {
        String value = parser.getText();
        // Strict UTF-8 input alone cannot detect unpaired surrogates introduced by JSON escapes.
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (!Character.isSurrogate(c)) continue;
            if (i + 1 == value.length() || !Character.isSurrogatePair(c, value.charAt(i + 1)))
                throw invalid("unpaired Unicode surrogate");
            i++;
        }
        return value;
    }

    private static List<String> array(JsonParser parser, String field, boolean values)
            throws IOException, SQLException {
        if (parser.currentToken() != JsonToken.START_ARRAY)
            throw invalid("expected array in " + field);
        List<String> items = new ArrayList<>();
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            if (!values) {
                items.add(requiredText(parser, field));
            } else if (parser.currentToken() == JsonToken.VALUE_NULL) {
                items.add(null);
            } else if (parser.currentToken() != null && parser.currentToken().isScalarValue()) {
                // getText preserves scale and precision even for unquoted numeric literals.
                items.add(text(parser));
            } else {
                throw invalid("expected scalar in " + field);
            }
        }
        return items;
    }

    private static final class Image {
        List<String> names, types, values;

        List<WalChange.ColumnValue> columns(String prefix) throws SQLException {
            if (names == null
                    || types == null
                    || values == null
                    || names.size() != types.size()
                    || names.size() != values.size())
                throw invalid("missing or unequal " + prefix + " name/type/value arrays");
            Set<String> seen = new HashSet<>();
            List<WalChange.ColumnValue> columns = new ArrayList<>(names.size());
            for (int i = 0; i < names.size(); i++) {
                if (!seen.add(names.get(i))) throw invalid("duplicate column in " + prefix);
                String value = values.get(i);
                // The plugin emits SQL NULL as the unquoted sentinel and text as e.g. 'null'.
                boolean isNull = value == null || "null".equalsIgnoreCase(value);
                if (!isNull
                        && value.length() >= 2
                        && value.startsWith("'")
                        && value.endsWith("'")) {
                    // Jackson decoded the JSON layer. Undo SQL quote doubling exactly once,
                    // only for plugin-quoted literals (including old keys), never raw text.
                    value = value.substring(1, value.length() - 1);
                    if (value.contains("''")) value = value.replace("''", "'");
                }
                columns.add(
                        new WalChange.ColumnValue(
                                names.get(i),
                                mapTypeNameToOid(types.get(i)),
                                isNull ? null : value,
                                isNull));
            }
            return columns;
        }
    }

    /** Map GaussDB type name to approximate PostgreSQL type OID. */
    static int mapTypeNameToOid(String typeName) {
        if (typeName == null) {
            return 25; // text
        }
        switch (typeName.toLowerCase(Locale.ROOT)) {
            case "integer":
            case "int":
            case "int4":
                return 23;
            case "bigint":
            case "int8":
                return 20;
            case "smallint":
            case "int2":
                return 21;
            case "boolean":
            case "bool":
                return 16;
            case "real":
            case "float4":
                return 700;
            case "double precision":
            case "float8":
                return 701;
            case "numeric":
            case "decimal":
                return 1700;
            case "character varying":
            case "varchar":
                return 1043;
            case "character":
            case "char":
                return 1042;
            case "text":
                return 25;
            case "timestamp without time zone":
            case "timestamp":
                return 1114;
            case "timestamp with time zone":
            case "timestamptz":
                return 1184;
            case "date":
                return 1082;
            case "time":
            case "time without time zone":
                return 1083;
            case "bytea":
                return 17;
            case "uuid":
                return 2950;
            default:
                return 25; // fallback to text
        }
    }

    private static SQLException invalid(String reason) {
        return new SQLException("Invalid WAL JSON: " + reason + "; refusing to advance checkpoint");
    }
}
