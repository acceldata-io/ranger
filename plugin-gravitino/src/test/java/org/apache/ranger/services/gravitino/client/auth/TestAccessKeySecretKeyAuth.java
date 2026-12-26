/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ranger.services.gravitino.client.auth;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyZeroInteractions;

import java.net.HttpURLConnection;
import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

public class TestAccessKeySecretKeyAuth {

    @Test
    public void missingKeysThrowAndDoNotSetHeaders() {
        HttpURLConnection conn = mock(HttpURLConnection.class);
        AccessKeySecretKeyAuth auth = new AccessKeySecretKeyAuth(env());

        IllegalStateException ex = assertThrows(IllegalStateException.class, () -> auth.apply(conn));

        assertTrue(ex.getMessage().contains(AccessKeySecretKeyAuth.ENV_ACCESS_KEY));
        assertTrue(ex.getMessage().contains(AccessKeySecretKeyAuth.ENV_SECRET_KEY));
        verifyZeroInteractions(conn);
    }

    @Test
    public void missingSecretKeyThrows() {
        HttpURLConnection conn = mock(HttpURLConnection.class);
        AccessKeySecretKeyAuth auth = new AccessKeySecretKeyAuth(
                env(AccessKeySecretKeyAuth.ENV_ACCESS_KEY, "ak"));

        IllegalStateException ex = assertThrows(IllegalStateException.class, () -> auth.apply(conn));

        assertTrue(ex.getMessage().contains(AccessKeySecretKeyAuth.ENV_SECRET_KEY));
        verifyZeroInteractions(conn);
    }

    @Test
    public void primaryEnvKeysAreApplied() {
        HttpURLConnection conn = mock(HttpURLConnection.class);
        AccessKeySecretKeyAuth auth = new AccessKeySecretKeyAuth(
                env(
                        AccessKeySecretKeyAuth.ENV_ACCESS_KEY, "ak",
                        AccessKeySecretKeyAuth.ENV_SECRET_KEY, "sk"));

        auth.apply(conn);

        verify(conn).setRequestProperty("accessKey", "ak");
        verify(conn).setRequestProperty("secretKey", "sk");
    }

    @Test
    public void alternateEnvKeysAreApplied() {
        HttpURLConnection conn = mock(HttpURLConnection.class);
        AccessKeySecretKeyAuth auth = new AccessKeySecretKeyAuth(
                env(
                        AccessKeySecretKeyAuth.ENV_ACCESS_KEY_ALT, "ak-alt",
                        AccessKeySecretKeyAuth.ENV_SECRET_KEY_ALT, "sk-alt"));

        auth.apply(conn);

        verify(conn).setRequestProperty("accessKey", "ak-alt");
        verify(conn).setRequestProperty("secretKey", "sk-alt");
    }

    @Test
    public void blankKeysAreTreatedAsMissing() {
        HttpURLConnection conn = mock(HttpURLConnection.class);
        AccessKeySecretKeyAuth auth = new AccessKeySecretKeyAuth(
                env(
                        AccessKeySecretKeyAuth.ENV_ACCESS_KEY, "  ",
                        AccessKeySecretKeyAuth.ENV_SECRET_KEY, "sk"));

        IllegalStateException ex = assertThrows(IllegalStateException.class, () -> auth.apply(conn));

        assertTrue(ex.getMessage().contains("missing"));
        verifyZeroInteractions(conn);
    }

    private static java.util.function.Function<String, String> env(String... keyValues) {
        Map<String, String> values = new HashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            values.put(keyValues[i], keyValues[i + 1]);
        }
        return values::get;
    }
}
