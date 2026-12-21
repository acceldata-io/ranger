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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Small HTTP control endpoint: POST /sync touches the force-sync trigger file,
 * GET /status returns the last usersync cycle.
 */
public class UsersyncControlServer {
	private static final Logger LOG = LoggerFactory.getLogger(UsersyncControlServer.class);

	static final long COOLDOWN_MS = 10_000L;

	private final int                 port;
	private final String              triggerFile;
	private final UsersyncCycleStatus status;
	private final LongSupplier        clock;
	private final Object              touchLock = new Object();

	private HttpServer      server;
	private ExecutorService executor;
	private Long            lastRequestedAt;

	public UsersyncControlServer(int port, String triggerFile, UsersyncCycleStatus status, LongSupplier clock) {
		this.port        = port;
		this.triggerFile = triggerFile;
		this.status      = status;
		this.clock       = clock;
	}

	public void start() {
		try {
			// Binds all interfaces on purpose, with no auth: xcentral-dp-service reaches this from another
			// pod through a ClusterIP Service. The 10 s cooldown on POST /sync limits abuse.
			server   = HttpServer.create(new InetSocketAddress(port), 0);
			executor = Executors.newSingleThreadExecutor(r -> {
				Thread t = new Thread(r, "usersync-control-http");
				t.setDaemon(true);
				return t;
			});
			server.setExecutor(executor);
			server.createContext("/sync", ex -> handle(ex, "POST", true));
			server.createContext("/status", ex -> handle(ex, "GET", false));
			// Any other path would get the JDK's text/html 404; answer with JSON instead.
			server.createContext("/", ex -> {
				try {
					respond(ex, 404, "{\"error\":\"not found\"}");
				} finally {
					ex.close();
				}
			});
			server.start();
		} catch (Throwable t) {
			LOG.error("Failed to start the usersync control endpoint on port " + port + "; usersync continues without it", t);
			stop();
		}
	}

	public void stop() {
		if (server != null) {
			server.stop(0);
			server = null;
		}
		if (executor != null) {
			executor.shutdownNow();
			executor = null;
		}
	}

	public int boundPort() {
		return server == null ? -1 : server.getAddress().getPort();
	}

	private void handle(HttpExchange ex, String method, boolean isSync) throws IOException {
		try {
			String path = ex.getRequestURI().getPath();
			if (!path.equals(isSync ? "/sync" : "/status")) {
				respond(ex, 404, "{\"error\":\"not found\"}");
			} else if (!method.equals(ex.getRequestMethod())) {
				ex.getResponseHeaders().set("Allow", method);
				respond(ex, 405, "{\"error\":\"method not allowed\"}");
			} else if (isSync) {
				handleSync(ex);
			} else {
				respond(ex, 200, statusJson(status.snapshot()));
			}
		} catch (Throwable t) {
			LOG.error("Usersync control request failed", t);
			respond(ex, 500, "{\"error\":" + quote(String.valueOf(t.getMessage())) + "}");
		} finally {
			ex.close();
		}
	}

	private void handleSync(HttpExchange ex) throws IOException {
		long requestedAt;
		synchronized (touchLock) {
			long now = clock.getAsLong();
			if (lastRequestedAt != null && now - lastRequestedAt < COOLDOWN_MS) {
				requestedAt = lastRequestedAt;
			} else {
				try {
					touch(now);
				} catch (IOException e) {
					LOG.error("Failed to touch the force sync trigger file " + triggerFile, e);
					respond(ex, 500, "{\"error\":" + quote("cannot write trigger file: " + e.getMessage()) + "}");
					return;
				}
				lastRequestedAt = now;
				requestedAt     = now;
				LOG.info("Force sync requested over HTTP at " + now);
			}
		}
		respond(ex, 202, "{\"requestedAt\":" + requestedAt + "}");
	}

	private void touch(long now) throws IOException {
		File f      = new File(triggerFile);
		File parent = f.getAbsoluteFile().getParentFile();
		if (parent != null && !parent.isDirectory() && !parent.mkdirs() && !parent.isDirectory()) {
			throw new IOException("cannot create directory " + parent);
		}
		if (!f.exists() && !f.createNewFile() && !f.exists()) {
			throw new IOException("cannot create " + f);
		}
		if (!f.setLastModified(now)) {
			throw new IOException("cannot set modified time on " + f);
		}
	}

	private static String statusJson(UsersyncCycleStatus.Snapshot s) {
		return "{\"lastCycleStartedAt\":" + (s.lastCycleStartedAt == null ? "null" : s.lastCycleStartedAt.toString())
				+ ",\"lastCycleFinishedAt\":" + (s.lastCycleFinishedAt == null ? "null" : s.lastCycleFinishedAt.toString())
				+ ",\"lastResult\":" + (s.lastResult == null ? "null" : quote(s.lastResult))
				+ ",\"lastError\":" + (s.lastError == null ? "null" : quote(s.lastError)) + "}";
	}

	static String quote(String v) {
		StringBuilder sb = new StringBuilder("\"");
		for (int i = 0; i < v.length(); i++) {
			char c = v.charAt(i);
			switch (c) {
				case '"':
					sb.append("\\\"");
					break;
				case '\\':
					sb.append("\\\\");
					break;
				case '\n':
					sb.append("\\n");
					break;
				case '\r':
					sb.append("\\r");
					break;
				case '\t':
					sb.append("\\t");
					break;
				default:
					if (c < 0x20) {
						sb.append(String.format("\\u%04x", (int) c));
					} else {
						sb.append(c);
					}
			}
		}
		return sb.append('"').toString();
	}

	private static void respond(HttpExchange ex, int code, String body) throws IOException {
		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		ex.getResponseHeaders().set("Content-Type", "application/json");
		ex.sendResponseHeaders(code, bytes.length);
		try (OutputStream os = ex.getResponseBody()) {
			os.write(bytes);
		}
	}
}
