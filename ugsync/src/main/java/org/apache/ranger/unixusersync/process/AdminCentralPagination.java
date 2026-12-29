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

import org.apache.commons.lang.StringUtils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;

/**
 * Client-side paging guards for Admin Central list calls. The identity APIs
 * Ranger reads do not return a reliable next-page flag, so the fetch loop
 * stops on an empty page, a short page, a repeated page, or a max-page cap.
 */
final class AdminCentralPagination {

	/** CP identity lists are 1-based; page 0 is treated as page 1. */
	static final int FIRST_PAGE = 1;

	private AdminCentralPagination() {
	}

	static boolean isLastPage(ArrayNode arr, int pageSize) {
		return arr == null || arr.size() == 0 || pageSize <= 0 || arr.size() < pageSize;
	}

	static boolean isRepeatedPage(String previousFingerprint, String currentFingerprint) {
		return StringUtils.isNotBlank(previousFingerprint)
				&& previousFingerprint.equals(currentFingerprint);
	}

	/**
	 * {@code true} after {@code maxPages} full pages have already been read and the
	 * current full page shows the directory is still going.
	 */
	static boolean exceededMaxPages(int fullPagesRead, int maxPages) {
		return maxPages > 0 && fullPagesRead > maxPages;
	}

	static String fingerprint(ArrayNode arr, String nameField) {
		if (arr == null || arr.size() == 0) {
			return "";
		}
		StringBuilder sb = new StringBuilder();
		sb.append(arr.size());
		for (JsonNode n : arr) {
			sb.append('\n');
			String name = nameFromNode(n, nameField);
			sb.append(name != null ? name : String.valueOf(n));
		}
		return sb.toString();
	}

	private static String nameFromNode(JsonNode n, String nameField) {
		if (n == null || n.isNull()) {
			return null;
		}
		if (n.isTextual()) {
			return n.asText();
		}
		if (n.isObject() && StringUtils.isNotBlank(nameField)) {
			return AdminCentralResponseParser.textOrNull(n.get(nameField));
		}
		return null;
	}
}
