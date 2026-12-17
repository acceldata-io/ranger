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

package org.apache.ranger.services.clickhouse.client;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.apache.ranger.plugin.client.HadoopException;
import org.apache.ranger.plugin.service.ResourceLookupContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ClickHouseResourceMgr {
    private static final Logger LOG = LoggerFactory.getLogger(ClickHouseResourceMgr.class);

    public static final String DATABASE = "database";
    public static final String TABLE    = "table";
    public static final String COLUMN   = "column";

    private ClickHouseResourceMgr() {
    }

    public static Map<String, Object> connectionTest(String serviceName, Map<String, String> configs) throws HadoopException {
        return ClickHouseClient.connectionTest(serviceName, configs);
    }

    public static List<String> getResources(String serviceName, Map<String, String> configs, ResourceLookupContext context) throws Exception {
        String                    userInput = context.getUserInput();
        String                    resource  = context.getResourceName();
        Map<String, List<String>> resources = context.getResources();

        if (serviceName == null || userInput == null || resource == null) {
            return Collections.emptyList();
        }

        List<String> databases = resources != null ? resources.get(DATABASE) : null;
        List<String> tables    = resources != null ? resources.get(TABLE) : null;
        List<String> columns   = resources != null ? resources.get(COLUMN) : null;

        try (ClickHouseClient client = new ClickHouseClient(serviceName, configs)) {
            switch (resource.trim().toLowerCase()) {
                case DATABASE:
                    return client.getDatabaseList(userInput, databases);
                case TABLE:
                    return client.getTableList(userInput, databases, tables);
                case COLUMN:
                    return client.getColumnList(userInput, databases, tables, columns);
                default:
                    LOG.debug("Lookup not supported for resource [{}]", resource);
                    return Collections.emptyList();
            }
        }
    }
}
