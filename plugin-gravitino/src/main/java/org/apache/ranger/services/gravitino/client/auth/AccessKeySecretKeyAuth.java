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
package org.apache.ranger.services.gravitino.client.auth;

import java.net.HttpURLConnection;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Custom header auth derived from accessKey/secretKey env vars.
 *
 * Header format (matches curl usage):
 * - accessKey: &lt;access-key-value&gt;
 * - secretKey: &lt;secret-key-value&gt;
 */
public final class AccessKeySecretKeyAuth implements GravitinoAuth {
    /**
     * Primary env var names (recommended for Helm charts).
     */
    public static final String ENV_ACCESS_KEY = "RANGER_GRAVITINO_ACCESS_KEY";
    /** Primary secret-key env var. */
    public static final String ENV_SECRET_KEY = "RANGER_GRAVITINO_SECRET_KEY";

    /**
     * Backward/alternate env var names.
     */
    public static final String ENV_ACCESS_KEY_ALT = "GRAVITINO_ACCESS_KEY";
    /** Alternate secret-key env var. */
    public static final String ENV_SECRET_KEY_ALT = "GRAVITINO_SECRET_KEY";

    /** Logger for this auth implementation. */
    private static final Logger LOG =
            LoggerFactory.getLogger(AccessKeySecretKeyAuth.class);

    /** Env lookup used to read the access and secret keys. */
    private final Function<String, String> getenv;

    /** Reads keys from the process environment. */
    public AccessKeySecretKeyAuth() {
        this(System::getenv);
    }

    /**
     * @param getenvFn env var lookup; tests may supply a fixed map,
     *     production uses {@link System#getenv(String)}
     */
    AccessKeySecretKeyAuth(final Function<String, String> getenvFn) {
        this.getenv = getenvFn != null ? getenvFn : System::getenv;
    }

    @Override
    public void apply(final HttpURLConnection conn) {
        String accessKey = firstNonBlank(
                getenv.apply(ENV_ACCESS_KEY), getenv.apply(ENV_ACCESS_KEY_ALT));
        String secretKey = firstNonBlank(
                getenv.apply(ENV_SECRET_KEY), getenv.apply(ENV_SECRET_KEY_ALT));
        if (accessKey == null || secretKey == null) {
            String message = missingKeysMessage(accessKey, secretKey);
            LOG.error(message);
            throw new IllegalStateException(message);
        }

        // Match header names used by the target service.
        conn.setRequestProperty("accessKey", accessKey);
        conn.setRequestProperty("secretKey", secretKey);
    }

    private static String missingKeysMessage(
            final String accessKey, final String secretKey) {
        String missing;
        String verb;
        if (accessKey == null && secretKey == null) {
            missing = ENV_ACCESS_KEY + " and " + ENV_SECRET_KEY
                    + " (or " + ENV_ACCESS_KEY_ALT + " and "
                    + ENV_SECRET_KEY_ALT + ")";
            verb = "are";
        } else if (accessKey == null) {
            missing = ENV_ACCESS_KEY + " (or " + ENV_ACCESS_KEY_ALT + ")";
            verb = "is";
        } else {
            missing = ENV_SECRET_KEY + " (or " + ENV_SECRET_KEY_ALT + ")";
            verb = "is";
        }
        return "AKSK auth is selected but " + missing + " " + verb
                + " missing; refusing to send an unauthenticated"
                + " Gravitino request";
    }

    private static String firstNonBlank(final String a, final String b) {
        String ta = trimToNull(a);
        return ta != null ? ta : trimToNull(b);
    }

    private static String trimToNull(final String v) {
        if (v == null) {
            return null;
        }
        String t = v.trim();
        return t.isEmpty() ? null : t;
    }
}
