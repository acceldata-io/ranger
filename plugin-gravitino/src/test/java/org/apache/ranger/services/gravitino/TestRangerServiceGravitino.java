/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ranger.services.gravitino;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.ranger.plugin.client.HadoopConfigHolder;
import org.apache.ranger.plugin.model.RangerService;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.service.ResourceLookupContext;
import org.junit.jupiter.api.Test;

public class TestRangerServiceGravitino {

    @Test
    public void lookupResourceDoesNotMutateUnmodifiableConfigs() throws Exception {
        Map<String, String> original = new HashMap<>();
        original.put("username", "admin");
        original.put("xstore.url", "http://127.0.0.1:1");
        original.put("xstore.auth.type", "none");
        Map<String, String> configs = Collections.unmodifiableMap(original);

        RangerServiceGravitino service = newService(configs);
        ResourceLookupContext context = new ResourceLookupContext();

        List<String> result = service.lookupResource(context);

        assertTrue(result.isEmpty());
        assertFalse(configs.containsKey(HadoopConfigHolder.RANGER_LOGIN_PASSWORD));
        assertEquals(3, configs.size());
    }

    @Test
    public void validateConfigDoesNotMutateUnmodifiableConfigs() throws Exception {
        Map<String, String> original = new HashMap<>();
        original.put("username", "admin");
        original.put("xstore.auth.type", "none");
        Map<String, String> configs = Collections.unmodifiableMap(original);

        RangerServiceGravitino service = newService(configs);

        Map<String, Object> result = service.validateConfig();

        assertEquals(Boolean.FALSE, result.get("connectivityStatus"));
        assertFalse(configs.containsKey(HadoopConfigHolder.RANGER_LOGIN_PASSWORD));
        assertEquals(2, configs.size());
    }

    private static RangerServiceGravitino newService(Map<String, String> configs) {
        RangerService rangerService = new RangerService("gravitino", "xstore-copy-test", "", null, configs);
        RangerServiceGravitino service = new RangerServiceGravitino();
        service.init(new RangerServiceDef(), rangerService);
        return service;
    }
}
