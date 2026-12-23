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

import com.ververica.cdc.connectors.gaussdb.internal.wal.WalReplicationStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.CodeSource;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/** Identify the deployed files even when Flink has renamed them in its blob cache. */
public final class JarDiagnostics {
    private JarDiagnostics() {}

    // Lazy so the standalone driver probe still runs without Flink on the classpath.
    private static final class RuntimeJars {
        static final String WAL = digestOf(WalReplicationStream.class);
        static final String DESERIALIZER =
                sameLocation(WalReplicationStream.class, TransactionDeserializer.class)
                        ? WAL
                        : digestOf(TransactionDeserializer.class);
    }

    static String describe() {
        return "walJarSha256="
                + RuntimeJars.WAL
                + ", deserializerJarSha256="
                + RuntimeJars.DESERIALIZER;
    }

    private static boolean sameLocation(Class<?> first, Class<?> second) {
        try {
            CodeSource source = first.getProtectionDomain().getCodeSource();
            return source != null && source.equals(second.getProtectionDomain().getCodeSource());
        } catch (SecurityException ignored) {
            return false;
        }
    }

    private static String digestOf(Class<?> type) {
        try {
            CodeSource source = type.getProtectionDomain().getCodeSource();
            URL location = source == null ? null : source.getLocation();
            if (location != null && "file".equals(location.getProtocol())) {
                Path path = Paths.get(location.toURI());
                if (Files.isRegularFile(path)) return sha256(path);
            }
        } catch (Exception ignored) {
            // Diagnostics must never block replication or disclose local filesystem paths.
        }
        return "unavailable";
    }

    public static String sha256(Path path) throws IOException, NoSuchAlgorithmException {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (InputStream in = Files.newInputStream(path)) {
            byte[] buffer = new byte[8192];
            int n;
            while ((n = in.read(buffer)) != -1) digest.update(buffer, 0, n);
        }
        StringBuilder hash = new StringBuilder();
        for (byte b : digest.digest()) hash.append(String.format("%02x", b & 0xff));
        return hash.toString();
    }
}
