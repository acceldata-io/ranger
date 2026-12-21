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

package org.apache.ranger.usergroupsync;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestUsersyncControlServer {
	@TempDir
	Path tmp;

	private UsersyncControlServer server;
	private final AtomicLong clock = new AtomicLong(1000L);
	private final UsersyncCycleStatus status = new UsersyncCycleStatus();

	@AfterEach
	void tearDown() {
		if (server != null) {
			server.stop();
		}
	}

	private File startServer(String relPath) {
		File trigger = tmp.resolve(relPath).toFile();
		server = new UsersyncControlServer(0, trigger.getPath(), status, clock::get);
		server.start();
		return trigger;
	}

	private String[] call(String method, String path) throws Exception {
		HttpURLConnection c = (HttpURLConnection) new URL("http://127.0.0.1:" + server.boundPort() + path).openConnection();
		c.setRequestMethod(method);
		int code = c.getResponseCode();
		InputStream in = code >= 400 ? c.getErrorStream() : c.getInputStream();
		String body = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
		return new String[] {String.valueOf(code), body, String.valueOf(c.getContentType())};
	}

	@Test
	void postTouchesTriggerAndReturnsRequestedAt() throws Exception {
		File trigger = startServer("trigger");
		String[] r = call("POST", "/sync");
		assertEquals("202", r[0]);
		assertEquals("{\"requestedAt\":1000}", r[1]);
		assertTrue(r[2].startsWith("application/json"));
		assertTrue(trigger.exists());
		assertEquals(1000L, trigger.lastModified());
	}

	@Test
	void secondPostWithin10sReusesRequestedAt() throws Exception {
		File trigger = startServer("trigger");
		call("POST", "/sync");
		clock.set(9000L);
		String[] r = call("POST", "/sync");
		assertEquals("202", r[0]);
		assertEquals("{\"requestedAt\":1000}", r[1]);
		assertEquals(1000L, trigger.lastModified());
	}

	@Test
	void postAfterCooldownTouchesAgain() throws Exception {
		File trigger = startServer("trigger");
		call("POST", "/sync");
		clock.set(11000L);
		String[] r = call("POST", "/sync");
		assertEquals("{\"requestedAt\":11000}", r[1]);
		assertEquals(11000L, trigger.lastModified());
	}

	@Test
	void statusBeforeFirstCycleIsAllNull() throws Exception {
		startServer("trigger");
		String[] r = call("GET", "/status");
		assertEquals("200", r[0]);
		assertEquals(
				"{\"lastCycleStartedAt\":null,\"lastCycleFinishedAt\":null,\"lastResult\":null,\"lastError\":null}", r[1]);
	}

	@Test
	void statusReflectsCycle() throws Exception {
		startServer("trigger");
		status.recordStart(5L);
		status.recordFinish(7L, false, "boom \"x\"\n");
		String[] r = call("GET", "/status");
		assertEquals(
				"{\"lastCycleStartedAt\":5,\"lastCycleFinishedAt\":7,\"lastResult\":\"FAILED\",\"lastError\":\"boom \\\"x\\\"\\n\"}",
				r[1]);
	}

	@Test
	void wrongMethodIs405AndUnknownPathIs404() throws Exception {
		startServer("trigger");
		assertEquals("405", call("GET", "/sync")[0]);
		assertEquals("405", call("POST", "/status")[0]);
		String[] nf = call("GET", "/nope");
		assertEquals("404", nf[0]);
		assertTrue(nf[2].startsWith("application/json"));
		assertEquals("404", call("GET", "/")[0]);
	}

	@Test
	void missingParentDirIsCreated() throws Exception {
		File trigger = startServer("sub/dir/trigger");
		assertEquals("202", call("POST", "/sync")[0]);
		assertTrue(trigger.exists());
	}
}
