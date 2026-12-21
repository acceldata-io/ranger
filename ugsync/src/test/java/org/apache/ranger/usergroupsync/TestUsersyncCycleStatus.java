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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.OutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import com.sun.net.httpserver.HttpServer;

import org.apache.ranger.ugsyncutil.model.FileSyncSourceInfo;
import org.apache.ranger.ugsyncutil.model.UgsyncAuditInfo;
import org.apache.ranger.unixusersync.config.UserGroupSyncConfig;
import org.apache.ranger.unixusersync.process.AdminCentralUserGroupBuilder;
import org.junit.jupiter.api.Test;

class TestUsersyncCycleStatus {

	@Test
	void startThenSuccess() {
		UsersyncCycleStatus status = new UsersyncCycleStatus();
		status.recordStart(1000L);
		status.recordFinish(1500L, true, null);

		UsersyncCycleStatus.Snapshot s = status.snapshot();
		assertEquals(Long.valueOf(1000L), s.lastCycleStartedAt);
		assertEquals(Long.valueOf(1500L), s.lastCycleFinishedAt);
		assertEquals("SUCCESS", s.lastResult);
		assertNull(s.lastError);
	}

	@Test
	void failureKeepsError() {
		UsersyncCycleStatus status = new UsersyncCycleStatus();
		status.recordStart(1000L);
		status.recordFinish(1200L, false, "Ranger 500");

		UsersyncCycleStatus.Snapshot s = status.snapshot();
		assertEquals("FAILED", s.lastResult);
		assertEquals("Ranger 500", s.lastError);
	}

	@Test
	void startOfNextCycleKeepsPreviousResultUntilFinish() {
		UsersyncCycleStatus status = new UsersyncCycleStatus();
		status.recordStart(1000L);
		status.recordFinish(1500L, true, null);
		status.recordStart(2000L);

		UsersyncCycleStatus.Snapshot s = status.snapshot();
		assertEquals(Long.valueOf(2000L), s.lastCycleStartedAt);
		assertEquals(Long.valueOf(1500L), s.lastCycleFinishedAt);
		assertEquals("SUCCESS", s.lastResult);
	}

	@Test
	void freshStatusIsEmpty() {
		UsersyncCycleStatus.Snapshot s = new UsersyncCycleStatus().snapshot();
		assertNull(s.lastCycleStartedAt);
		assertNull(s.lastCycleFinishedAt);
		assertNull(s.lastResult);
		assertNull(s.lastError);
	}

	@Test
	void builderReportsSwallowedSinkFailure() throws Throwable {
		HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/", exchange -> {
			byte[] body = "[]".getBytes(StandardCharsets.UTF_8);
			exchange.sendResponseHeaders(200, body.length);
			try (OutputStream os = exchange.getResponseBody()) {
				os.write(body);
			}
		});
		server.start();
		Properties prop = null;
		String oldBaseUrl = null;
		try {
			UserGroupSyncConfig config = UserGroupSyncConfig.getInstance();
			prop = (Properties) getField(config, "prop");
			oldBaseUrl = prop.getProperty("ranger.usersync.admincentral.base.url");
			prop.setProperty(
					"ranger.usersync.admincentral.base.url", "http://127.0.0.1:" + server.getAddress().getPort());

			AdminCentralUserGroupBuilder builder = new AdminCentralUserGroupBuilder();
			Class<?> clientClass = Class.forName("org.apache.ranger.unixusersync.process.AdminCentralRestClient");
			Constructor<?> ctor =
					clientClass.getDeclaredConstructor(int.class, int.class, String.class, String.class, String.class, String.class);
			ctor.setAccessible(true);
			setField(builder, "restClient", ctor.newInstance(2000, 2000, "none", null, null, ""));
			setField(builder, "fileSyncSourceInfo", new FileSyncSourceInfo());
			setField(builder, "ugsyncAuditInfo", new UgsyncAuditInfo());

			assertTrue(builder.isLastUpdateSinkSuccessful());
			assertNull(builder.getLastUpdateSinkError());

			builder.updateSink(new StubSink(true));
			assertFalse(builder.isLastUpdateSinkSuccessful());
			assertTrue(builder.getLastUpdateSinkError().contains("boom"));

			builder.updateSink(new StubSink(false));
			assertTrue(builder.isLastUpdateSinkSuccessful());
			assertNull(builder.getLastUpdateSinkError());
		} finally {
			if (prop != null) {
				if (oldBaseUrl == null) {
					prop.remove("ranger.usersync.admincentral.base.url");
				} else {
					prop.setProperty("ranger.usersync.admincentral.base.url", oldBaseUrl);
				}
			}
			server.stop(0);
		}
	}

	private static final class StubSink implements UserGroupSink {
		private final boolean failAdd;

		StubSink(boolean failAdd) {
			this.failAdd = failAdd;
		}

		@Override
		public void init() {}

		@Override
		public void postUserGroupAuditInfo(UgsyncAuditInfo ugsyncAuditInfo) {}

		@Override
		public void addOrUpdateUsersGroups(
				Map<String, Map<String, String>> sourceGroups,
				Map<String, Map<String, String>> sourceUsers,
				Map<String, Set<String>> sourceGroupUsers,
				boolean computeDeletes) {
			if (failAdd) {
				throw new RuntimeException("boom");
			}
		}
	}

	private static Object getField(Object target, String name) throws Exception {
		Field f = target.getClass().getDeclaredField(name);
		f.setAccessible(true);
		return f.get(target);
	}

	private static void setField(Object target, String name, Object value) throws Exception {
		Class<?> c = target.getClass();
		while (c != null) {
			try {
				Field f = c.getDeclaredField(name);
				f.setAccessible(true);
				f.set(target, value);
				return;
			} catch (NoSuchFieldException e) {
				c = c.getSuperclass();
			}
		}
		throw new NoSuchFieldException(name);
	}
}
