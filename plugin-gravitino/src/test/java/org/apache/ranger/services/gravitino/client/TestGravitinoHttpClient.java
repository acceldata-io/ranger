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

package org.apache.ranger.services.gravitino.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

public class TestGravitinoHttpClient {

    private HttpServer server;
    private String baseUrl;
    private final AtomicInteger metalakeCalls = new AtomicInteger();

    @BeforeEach
    public void startServer() throws IOException {
        metalakeCalls.set(0);
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/metalakes", this::handleMetalakes);
        server.createContext("/api/metalakes/ml/catalogs/cat/schemas/sch/tables/tbl", this::handleTable);
        server.createContext("/api/metalakes/ml/catalogs/cat/schemas/sch/models/mdl/versions", this::handleVersions);
        server.start();
        baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    public void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    public void listMetalakesReadsIdentifiersAndClosesConnection() throws Exception {
        GravitinoHttpClient client = newClient();

        List<String> names = client.listMetalakes("*");

        assertEquals(Arrays.asList("ml", "other"), names);
        assertEquals(1, metalakeCalls.get());
    }

    @Test
    public void lookupFailureReturnsEmptyAndAllowsTheNextCall() throws Exception {
        server.removeContext("/api/metalakes");
        server.createContext("/api/metalakes", exchange -> {
            int call = metalakeCalls.incrementAndGet();
            if (call == 1) {
                write(exchange, 500, largeErrorBody());
            } else {
                write(exchange, 200, "{\"identifiers\":[{\"name\":\"ml\"}]}");
            }
        });
        GravitinoHttpClient client = newClient();

        List<String> failed = client.listMetalakes("*");
        List<String> recovered = client.listMetalakes("*");

        assertTrue(failed.isEmpty());
        assertEquals(Arrays.asList("ml"), recovered);
        assertEquals(2, metalakeCalls.get());
    }

    @Test
    public void listColumnsAndVersionsParseSuccessBodies() throws Exception {
        GravitinoHttpClient client = newClient();

        List<String> columns = client.listColumns("ml", "cat", "sch", "tbl", "*");
        List<String> versions = client.listModelVersions("ml", "cat", "sch", "mdl", "*");

        assertEquals(Arrays.asList("id", "name"), columns);
        assertEquals(Arrays.asList("1", "2"), versions);
    }

    @Test
    public void trailingSlashOnBaseUrlDoesNotProduceDoubleSlashPath() throws Exception {
        Map<String, String> configs = configs();
        configs.put("xstore.url", baseUrl + "/");
        GravitinoHttpClient client = new GravitinoHttpClient(serviceName() + "-slash", configs);

        List<String> names = client.listMetalakes("*");

        assertEquals(Arrays.asList("ml", "other"), names);
        assertEquals(1, metalakeCalls.get());
    }

    @Test
    public void connectionTestSucceedsAndFailsWithoutLeaking() {
        Map<String, Object> ok = GravitinoHttpClient.connectionTest(serviceName(), configs());
        assertEquals(Boolean.TRUE, ok.get("connectivityStatus"));

        server.removeContext("/api/metalakes");
        server.createContext("/api/metalakes", exchange -> write(exchange, 403, largeErrorBody()));

        Map<String, Object> failed = GravitinoHttpClient.connectionTest(serviceName(), configs());
        assertEquals(Boolean.FALSE, failed.get("connectivityStatus"));
        assertTrue(String.valueOf(failed.get("message")).contains("403"));

        server.removeContext("/api/metalakes");
        server.createContext("/api/metalakes", this::handleMetalakes);

        Map<String, Object> afterFailure = GravitinoHttpClient.connectionTest(serviceName(), configs());
        assertEquals(Boolean.TRUE, afterFailure.get("connectivityStatus"));
    }

    private GravitinoHttpClient newClient() {
        return new GravitinoHttpClient(serviceName(), configs());
    }

    private String serviceName() {
        return "xstore-http-" + server.getAddress().getPort();
    }

    private Map<String, String> configs() {
        Map<String, String> configs = new HashMap<>();
        configs.put("username", "admin");
        configs.put("xstore.url", baseUrl);
        configs.put("xstore.auth.type", "none");
        return configs;
    }

    private void handleMetalakes(HttpExchange exchange) throws IOException {
        metalakeCalls.incrementAndGet();
        write(exchange, 200, "{\"identifiers\":[{\"name\":\"ml\"},{\"name\":\"other\"}]}");
    }

    private void handleTable(HttpExchange exchange) throws IOException {
        write(exchange, 200, "{\"table\":{\"name\":\"tbl\",\"columns\":[{\"name\":\"id\"},{\"name\":\"name\"}]}}");
    }

    private void handleVersions(HttpExchange exchange) throws IOException {
        write(exchange, 200, "{\"versions\":[\"1\",\"2\"]}");
    }

    private static String largeErrorBody() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 4000; i++) {
            sb.append("error-body-");
        }
        return sb.toString();
    }

    private static void write(HttpExchange exchange, int code, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(code, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
