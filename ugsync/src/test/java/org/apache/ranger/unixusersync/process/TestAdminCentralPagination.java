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

package org.apache.ranger.unixusersync.process;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

class TestAdminCentralPagination {

	private final ObjectMapper mapper = new ObjectMapper();

	@Test
	void firstPageIsOneBased() {
		assertEquals(1, AdminCentralPagination.FIRST_PAGE);
	}

	@Test
	void emptyOrShortPageEndsTheLoop() {
		assertTrue(AdminCentralPagination.isLastPage(null, 100));
		assertTrue(AdminCentralPagination.isLastPage(mapper.createArrayNode(), 100));
		assertTrue(AdminCentralPagination.isLastPage(users("alice"), 100));
		assertTrue(AdminCentralPagination.isLastPage(users("alice", "bob"), 0));
	}

	@Test
	void fullPageContinues() {
		assertFalse(AdminCentralPagination.isLastPage(users("alice", "bob"), 2));
	}

	@Test
	void repeatedFingerprintIsDetected() {
		String first = AdminCentralPagination.fingerprint(users("alice", "bob"), "username");
		String same = AdminCentralPagination.fingerprint(users("alice", "bob"), "username");
		String next = AdminCentralPagination.fingerprint(users("carol"), "username");

		assertTrue(AdminCentralPagination.isRepeatedPage(first, same));
		assertFalse(AdminCentralPagination.isRepeatedPage(first, next));
		assertFalse(AdminCentralPagination.isRepeatedPage(null, first));
	}

	@Test
	void maxPagesAllowsOneProbeAfterTheCap() {
		assertFalse(AdminCentralPagination.exceededMaxPages(10000, 10000));
		assertTrue(AdminCentralPagination.exceededMaxPages(10001, 10000));
	}

	private ArrayNode users(String... names) {
		ArrayNode arr = mapper.createArrayNode();
		for (String name : names) {
			ObjectNode u = mapper.createObjectNode();
			u.put("username", name);
			arr.add(u);
		}
		return arr;
	}
}
