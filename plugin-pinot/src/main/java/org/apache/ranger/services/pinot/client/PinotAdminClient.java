/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.ranger.services.pinot.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.lang.StringUtils;
import org.apache.ranger.plugin.util.PasswordUtils;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Calls the Pinot controller REST API for Ranger Admin: the connection test and the database / table lookup that
 * fills policy resources. Controllers are tried in order until one answers. Authentication: none, Basic (user name
 * and password) or OAuth 2.0 client credentials (a token is fetched per client instance).
 *
 * Never puts a password, a client secret or a token into an exception message or a log line.
 */
public class PinotAdminClient {
    public static final String CONFIG_CONTROLLER_URL       = "controller.url";
    public static final String CONFIG_AUTHENTICATION_TYPE  = "authentication.type";
    public static final String CONFIG_USERNAME             = "username";
    public static final String CONFIG_PASSWORD             = "password";
    public static final String CONFIG_OAUTH2_TOKEN_URL     = "oauth2.token.url";
    public static final String CONFIG_OAUTH2_CLIENT_ID     = "oauth2.client.id";
    public static final String CONFIG_OAUTH2_CLIENT_SECRET = "oauth2.client.secret";
    public static final String CONFIG_OAUTH2_SCOPE         = "oauth2.scope";
    // Pinot's service token source (client_credentials by default) and its own settings, one key=value per line:
    // any source other than client_credentials runs Pinot's token-source code (PinotServiceTokens)
    public static final String CONFIG_OAUTH2_SOURCE           = "oauth2.source";
    public static final String CONFIG_OAUTH2_SOURCE_SETTINGS  = "oauth2.source.properties";
    public static final String CONFIG_OAUTH2_SOURCE_JAVA_HOME = "oauth2.source.java.home";
    static final String        SOURCE_CLIENT_CREDENTIALS      = "client_credentials";

    static final int  TIMEOUT_MS  = 10_000;
    static final int  MAX_ANSWER  = 4 * 1024 * 1024;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    // Service tokens shared by every client with the same token settings: Ranger Admin creates a client for each Test
    // Connection and each lookup, which would otherwise fetch a token (or start a JVM for it) every time. Keyed by a
    // hash of the settings, the secret included, so a changed secret gets its own token; never logged
    private static final ConcurrentHashMap<String, CachedToken> TOKENS = new ConcurrentHashMap<>();
    static final long DEFAULT_TOKEN_SECONDS = 300; // when the provider gives no lifetime
    static final long TOKEN_SKEW_SECONDS    = 60;  // a token is renewed this long before it expires
    static final int  MAX_TOKENS            = 100;

    private final List<String> controllers;
    private final String       authType;
    private final String       username;
    private final String       password;
    private final String       tokenUrl;
    private final String       clientId;
    private final String       clientSecret;
    private final String       scope;
    private final String       source;
    private final Map<String, String> sourceSettings;
    private final String       javaHome;
    private       String       authorization;
    private       boolean      authorizationFromCache;
    private final String       tokenKey;

    public PinotAdminClient(Map<String, String> configs) {
        String urls = StringUtils.trimToEmpty(configs.get(CONFIG_CONTROLLER_URL));

        if (urls.isEmpty()) {
            throw new IllegalArgumentException("'" + CONFIG_CONTROLLER_URL + "' is required");
        }

        List<String> list = new ArrayList<>();

        for (String url : urls.split(",")) {
            url = StringUtils.stripEnd(url.trim(), "/");

            if (!url.isEmpty()) {
                if (!url.startsWith("http://") && !url.startsWith("https://")) {
                    throw new IllegalArgumentException("'" + CONFIG_CONTROLLER_URL + "' must start with http:// or https://: " + url);
                }

                list.add(url);
            }
        }

        this.controllers  = Collections.unmodifiableList(list);
        this.authType     = StringUtils.defaultIfBlank(configs.get(CONFIG_AUTHENTICATION_TYPE), "basic").trim().toLowerCase();
        this.username     = StringUtils.trimToNull(configs.get(CONFIG_USERNAME));
        // Ranger Admin stores the service's "password" setting encrypted; a plain value is used as given
        this.password     = configs.get(CONFIG_PASSWORD) != null ? PasswordUtils.getDecryptPassword(configs.get(CONFIG_PASSWORD)) : null;
        this.tokenUrl     = StringUtils.trimToNull(configs.get(CONFIG_OAUTH2_TOKEN_URL));
        this.clientId     = StringUtils.trimToNull(configs.get(CONFIG_OAUTH2_CLIENT_ID));
        this.clientSecret = clientSecret(configs);
        this.scope        = StringUtils.trimToNull(configs.get(CONFIG_OAUTH2_SCOPE));
        this.source       = StringUtils.defaultIfBlank(configs.get(CONFIG_OAUTH2_SOURCE), SOURCE_CLIENT_CREDENTIALS).trim();
        this.javaHome     = StringUtils.trimToNull(configs.get(CONFIG_OAUTH2_SOURCE_JAVA_HOME));
        this.sourceSettings = sourceSettings(configs);
        this.tokenKey       = "oauth2".equals(authType) ? tokenKey() : null;

        switch (authType) {
            case "none":
                break;
            case "basic":
                if (username == null) {
                    throw new IllegalArgumentException("'" + CONFIG_USERNAME + "' is required for Basic authentication");
                }
                break;
            case "oauth2":
                if (!SOURCE_CLIENT_CREDENTIALS.equals(source)) {
                    break; // Pinot's token source checks its own settings, with Pinot's messages
                }

                if (tokenUrl == null || clientId == null || StringUtils.isEmpty(clientSecret)) {
                    throw new IllegalArgumentException("'" + CONFIG_OAUTH2_TOKEN_URL + "', '" + CONFIG_OAUTH2_CLIENT_ID + "' and the client secret ('" + CONFIG_PASSWORD + "') are required for OAuth 2.0");
                }
                break;
            default:
                throw new IllegalArgumentException("Unknown '" + CONFIG_AUTHENTICATION_TYPE + "' " + authType + "; expected none, basic or oauth2");
        }
    }

    /** Checks that a controller is up (GET /health) and that the configured credentials may list tables. */
    public void testConnection() throws IOException {
        get("/health", null);
        get("/tables", null);
    }

    /** The cluster's databases (GET /databases). */
    public List<String> getDatabases() throws IOException {
        return strings(MAPPER.readTree(get("/databases", null)));
    }

    /** The raw names of a database's tables (GET /tables with the database header). */
    public List<String> getTables(String database) throws IOException {
        JsonNode tables = MAPPER.readTree(get("/tables", database)).get("tables");

        return tables == null ? Collections.<String>emptyList() : strings(tables);
    }

    String get(String path, String database) throws IOException {
        IOException last = null;

        for (String controller : controllers) {
            try {
                return call(controller + path, database);
            } catch (PinotHttpException e) {
                if (e.getStatus() == 401 && dropCachedToken()) {
                    return call(controller + path, database); // the shared token was revoked or expired early: a new one, once
                }

                throw e; // the controller answered: another controller answers the same
            } catch (IOException e) {
                last = e;
            }
        }

        throw last != null ? last : new IOException("No controller configured");
    }

    private String call(String url, String database) throws IOException {
        HttpURLConnection conn = open(url);

        conn.setRequestMethod("GET");
        // JSON for the lookups, but /health answers text/plain: an Accept without a fallback gets 406
        conn.setRequestProperty("Accept", "application/json, text/plain;q=0.9, */*;q=0.8");

        if (database != null) {
            conn.setRequestProperty("database", database);
        }

        String auth = authorization();

        if (auth != null) {
            conn.setRequestProperty("Authorization", auth);
        }

        try {
            int status = conn.getResponseCode();

            if (status / 100 != 2) {
                throw new PinotHttpException(status, "GET " + url + " answered " + status);
            }

            return read(conn.getInputStream());
        } finally {
            conn.disconnect();
        }
    }

    private synchronized String authorization() throws IOException {
        switch (authType) {
            case "basic":
                String pair = username + ":" + StringUtils.defaultString(password);
                return "Basic " + Base64.getEncoder().encodeToString(pair.getBytes(StandardCharsets.UTF_8));
            case "oauth2":
                if (authorization == null) {
                    long        now    = System.currentTimeMillis();
                    CachedToken cached = TOKENS.get(tokenKey);

                    if (cached != null && cached.renewAt > now) {
                        authorization          = cached.authorization;
                        authorizationFromCache = true;
                    } else {
                        Token token = SOURCE_CLIENT_CREDENTIALS.equals(source) ? fetchToken() : sourceToken(PinotServiceTokens.fetch(sourceSettings, javaHome));

                        authorization          = "Bearer " + token.value;
                        authorizationFromCache = false;

                        if (TOKENS.size() >= MAX_TOKENS) {
                            TOKENS.entrySet().removeIf(e -> e.getValue().renewAt <= now);
                        }

                        if (TOKENS.size() < MAX_TOKENS) {
                            TOKENS.put(tokenKey, new CachedToken(authorization, now + TimeUnit.SECONDS.toMillis(Math.max(0, token.lifetimeSeconds - TOKEN_SKEW_SECONDS))));
                        }
                    }
                }
                return authorization;
            default:
                return null;
        }
    }

    /** The settings of Pinot's token source, as Pinot's service token namespace has them (without its prefix). */
    static Map<String, String> sourceSettings(Map<String, String> configs) {
        Map<String, String> ret = new LinkedHashMap<>();

        for (String line : StringUtils.defaultString(configs.get(CONFIG_OAUTH2_SOURCE_SETTINGS)).split("\\r?\\n")) {
            line = line.trim();

            int eq = line.indexOf('=');

            if (!line.isEmpty() && !line.startsWith("#") && eq > 0) {
                ret.put(line.substring(0, eq).trim(), line.substring(eq + 1).trim());
            }
        }

        ret.put("source", StringUtils.defaultIfBlank(configs.get(CONFIG_OAUTH2_SOURCE), SOURCE_CLIENT_CREDENTIALS).trim());
        putIfNotBlank(ret, "token.url", configs.get(CONFIG_OAUTH2_TOKEN_URL));
        putIfNotBlank(ret, "client.id", configs.get(CONFIG_OAUTH2_CLIENT_ID));
        putIfNotBlank(ret, "scope", configs.get(CONFIG_OAUTH2_SCOPE));

        String secret = clientSecret(configs);

        if (StringUtils.isNotEmpty(secret)) {
            ret.put("client.secret", secret);
        }

        return ret;
    }

    /**
     * The OAuth 2.0 client secret: the service's "password" setting, which Ranger Admin stores encrypted and answers
     * masked (it does so only for the setting named "password"); "oauth2.client.secret", in clear text in Ranger, is
     * still read for services set up before.
     */
    static String clientSecret(Map<String, String> configs) {
        String password = configs.get(CONFIG_PASSWORD);

        return StringUtils.isNotEmpty(password) ? PasswordUtils.getDecryptPassword(password) : configs.get(CONFIG_OAUTH2_CLIENT_SECRET);
    }

    private static void putIfNotBlank(Map<String, String> map, String key, String value) {
        if (StringUtils.isNotBlank(value)) {
            map.put(key, value.trim());
        }
    }

    private Token fetchToken() throws IOException {
        HttpURLConnection conn = open(tokenUrl);
        String form = "grant_type=client_credentials" + (scope != null ? "&scope=" + URLEncoder.encode(scope, "UTF-8") : "");
        String pair = URLEncoder.encode(clientId, "UTF-8") + ":" + URLEncoder.encode(clientSecret, "UTF-8");

        conn.setRequestMethod("POST");
        conn.setDoOutput(true);
        conn.setRequestProperty("Content-Type", "application/x-www-form-urlencoded");
        conn.setRequestProperty("Accept", "application/json");
        conn.setRequestProperty("Authorization", "Basic " + Base64.getEncoder().encodeToString(pair.getBytes(StandardCharsets.UTF_8)));

        try {
            try (OutputStream out = conn.getOutputStream()) {
                out.write(form.getBytes(StandardCharsets.UTF_8));
            }

            int status = conn.getResponseCode();

            if (status / 100 != 2) {
                // Do not include the body: some providers echo the request
                throw new PinotHttpException(status, "Token endpoint answered " + status);
            }

            JsonNode answer    = MAPPER.readTree(read(conn.getInputStream()));
            JsonNode token     = answer.get("access_token");
            JsonNode expiresIn = answer.get("expires_in");

            if (token == null || !token.isTextual() || token.asText().isEmpty()) {
                throw new IOException("Token endpoint answer has no access_token");
            }

            return new Token(token.asText(), expiresIn != null && expiresIn.canConvertToLong() ? expiresIn.asLong() : jwtLifetime(token.asText()));
        } finally {
            conn.disconnect();
        }
    }

    private static HttpURLConnection open(String url) throws IOException {
        HttpURLConnection conn = (HttpURLConnection) new URL(url).openConnection();

        conn.setConnectTimeout(TIMEOUT_MS);
        conn.setReadTimeout(TIMEOUT_MS);
        conn.setInstanceFollowRedirects(false);

        return conn;
    }

    private static String read(InputStream in) throws IOException {
        try (InputStream is = in) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buf = new byte[8192];
            int n;

            while ((n = is.read(buf)) > 0) {
                out.write(buf, 0, n);

                if (out.size() > MAX_ANSWER) {
                    throw new IOException("Answer larger than " + MAX_ANSWER + " bytes");
                }
            }

            return new String(out.toByteArray(), StandardCharsets.UTF_8);
        }
    }

    private static List<String> strings(JsonNode node) throws IOException {
        if (node == null || !node.isArray()) {
            throw new IOException("Unexpected answer from the Pinot controller: expected a JSON array");
        }

        List<String> ret = new ArrayList<>();

        for (JsonNode n : node) {
            if (n.isTextual()) {
                ret.add(n.asText());
            }
        }

        return ret;
    }

    /** The controller (or token endpoint) answered with a non-2xx status. */
    /** Drops this client's token from the shared cache when it came from there; true when a new token may be fetched. */
    private synchronized boolean dropCachedToken() {
        if (!authorizationFromCache || authorization == null) {
            return false;
        }

        CachedToken cached = TOKENS.get(tokenKey);

        if (cached != null && authorization.equals(cached.authorization)) {
            TOKENS.remove(tokenKey, cached);
        }

        authorization          = null;
        authorizationFromCache = false;

        return true;
    }

    /** A token from Pinot's token source, which gives no lifetime: the JWT's own, or the default. */
    private static Token sourceToken(String value) {
        return new Token(value, jwtLifetime(value));
    }

    /** Seconds left until the token's "exp" when it is a JWT; the default lifetime otherwise. */
    static long jwtLifetime(String token) {
        String[] parts = token.split("\\.");

        if (parts.length == 3) {
            try {
                JsonNode exp = MAPPER.readTree(Base64.getUrlDecoder().decode(parts[1])).get("exp");

                if (exp != null && exp.canConvertToLong()) {
                    return exp.asLong() - TimeUnit.MILLISECONDS.toSeconds(System.currentTimeMillis());
                }
            } catch (IOException | IllegalArgumentException ignored) {
                // not a JWT: the default lifetime
            }
        }

        return DEFAULT_TOKEN_SECONDS;
    }

    /** SHA-256 of every setting that decides which token is fetched. */
    private String tokenKey() {
        StringBuilder sb = new StringBuilder();

        for (String value : new String[] {tokenUrl, clientId, clientSecret, scope, source, javaHome}) {
            sb.append(StringUtils.defaultString(value)).append('\u0000');
        }

        for (Map.Entry<String, String> e : new TreeMap<>(sourceSettings).entrySet()) {
            sb.append(e.getKey()).append('=').append(e.getValue()).append('\u0000');
        }

        try {
            return Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256").digest(sb.toString().getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Forgets every shared token (for tests). */
    static void clearTokens() {
        TOKENS.clear();
    }

    private static final class Token {
        final String value;
        final long   lifetimeSeconds;

        Token(String value, long lifetimeSeconds) {
            this.value           = value;
            this.lifetimeSeconds = lifetimeSeconds;
        }
    }

    private static final class CachedToken {
        final String authorization;
        final long   renewAt;

        CachedToken(String authorization, long renewAt) {
            this.authorization = authorization;
            this.renewAt       = renewAt;
        }
    }

    public static class PinotHttpException extends IOException {
        private final int status;

        public PinotHttpException(int status, String message) {
            super(message);

            this.status = status;
        }

        public int getStatus() {
            return status;
        }
    }
}
