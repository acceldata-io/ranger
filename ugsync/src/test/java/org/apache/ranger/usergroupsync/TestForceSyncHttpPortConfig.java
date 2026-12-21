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

import java.lang.reflect.Field;
import java.util.Properties;
import org.apache.ranger.unixusersync.config.UserGroupSyncConfig;
import org.junit.jupiter.api.Test;

class TestForceSyncHttpPortConfig {
	private static final String KEY = UserGroupSyncConfig.UGSYNC_FORCE_SYNC_HTTP_PORT;

	private static int portFor(String value) throws Exception {
		UserGroupSyncConfig config = UserGroupSyncConfig.getInstance();
		Field f = config.getClass().getDeclaredField("prop");
		f.setAccessible(true);
		Properties prop = (Properties) f.get(config);
		String old = prop.getProperty(KEY);
		try {
			if (value == null) {
				prop.remove(KEY);
			} else {
				prop.setProperty(KEY, value);
			}
			return config.getForceSyncHttpPort();
		} finally {
			if (old == null) {
				prop.remove(KEY);
			} else {
				prop.setProperty(KEY, old);
			}
		}
	}

	@Test
	void validPortIsReturned() throws Exception {
		assertEquals(8095, portFor("8095"));
		assertEquals(8095, portFor(" 8095 "));
	}

	@Test
	void unsetOrInvalidPortDisablesEndpoint() throws Exception {
		assertEquals(0, portFor(null));
		assertEquals(0, portFor(""));
		assertEquals(0, portFor("abc"));
		assertEquals(0, portFor("-1"));
		assertEquals(0, portFor("65536"));
	}
}
