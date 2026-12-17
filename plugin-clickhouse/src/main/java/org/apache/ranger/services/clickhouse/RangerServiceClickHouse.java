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

package org.apache.ranger.services.clickhouse;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.ranger.plugin.client.HadoopException;
import org.apache.ranger.plugin.model.RangerService;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.service.RangerBaseService;
import org.apache.ranger.plugin.service.ResourceLookupContext;
import org.apache.ranger.services.clickhouse.client.ClickHouseResourceMgr;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Ranger Admin side service implementation for ClickHouse: Test Connection and
 * resource lookup (autocomplete). Authorization itself is enforced elsewhere.
 */
public class RangerServiceClickHouse extends RangerBaseService {
    private static final Logger LOG = LoggerFactory.getLogger(RangerServiceClickHouse.class);

    public RangerServiceClickHouse() {
        super();
    }

    @Override
    public void init(RangerServiceDef serviceDef, RangerService service) {
        super.init(serviceDef, service);
    }

    @Override
    public Map<String, Object> validateConfig() throws Exception {
        Map<String, Object> ret         = new HashMap<>();
        String              serviceName = getServiceName();

        LOG.debug("==> RangerServiceClickHouse.validateConfig service=[{}]", serviceName);

        if (configs != null) {
            try {
                ret = ClickHouseResourceMgr.connectionTest(serviceName, configs);
            } catch (HadoopException e) {
                LOG.error("<== RangerServiceClickHouse.validateConfig failed", e);
                throw e;
            }
        }

        LOG.debug("<== RangerServiceClickHouse.validateConfig response={}", ret);
        return ret;
    }

    @Override
    public List<String> lookupResource(ResourceLookupContext context) throws Exception {
        List<String> ret = new ArrayList<>();

        LOG.debug("==> RangerServiceClickHouse.lookupResource context={}", context);

        if (context != null) {
            try {
                ret = ClickHouseResourceMgr.getResources(getServiceName(), getConfigs(), context);
            } catch (Exception e) {
                LOG.error("<== RangerServiceClickHouse.lookupResource failed", e);
                throw e;
            }
        }

        LOG.debug("<== RangerServiceClickHouse.lookupResource returned {}", ret);
        return ret;
    }
}
