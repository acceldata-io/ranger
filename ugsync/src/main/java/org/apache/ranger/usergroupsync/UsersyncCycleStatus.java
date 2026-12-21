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

/** Thread-safe record of the most recent usersync cycle; one instance per process. */
public class UsersyncCycleStatus {
	public static final String RESULT_SUCCESS = "SUCCESS";
	public static final String RESULT_FAILED  = "FAILED";

	public static final class Snapshot {
		public final Long   lastCycleStartedAt;
		public final Long   lastCycleFinishedAt;
		public final String lastResult;
		public final String lastError;

		Snapshot(Long lastCycleStartedAt, Long lastCycleFinishedAt, String lastResult, String lastError) {
			this.lastCycleStartedAt  = lastCycleStartedAt;
			this.lastCycleFinishedAt = lastCycleFinishedAt;
			this.lastResult          = lastResult;
			this.lastError           = lastError;
		}
	}

	private Long   lastCycleStartedAt;
	private Long   lastCycleFinishedAt;
	private String lastResult;
	private String lastError;

	public synchronized void recordStart(long nowMs) {
		lastCycleStartedAt = nowMs;
	}

	public synchronized void recordFinish(long nowMs, boolean success, String error) {
		lastCycleFinishedAt = nowMs;
		lastResult          = success ? RESULT_SUCCESS : RESULT_FAILED;
		lastError           = success ? null : error;
	}

	public synchronized Snapshot snapshot() {
		return new Snapshot(lastCycleStartedAt, lastCycleFinishedAt, lastResult, lastError);
	}
}
