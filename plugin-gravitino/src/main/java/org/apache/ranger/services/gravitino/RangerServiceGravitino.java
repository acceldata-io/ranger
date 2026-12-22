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
package org.apache.ranger.services.gravitino;

import org.apache.ranger.plugin.client.HadoopConfigHolder;
import org.apache.ranger.plugin.client.HadoopException;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItem;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItemAccess;
import org.apache.ranger.plugin.model.RangerService;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.service.RangerBaseService;
import org.apache.ranger.plugin.service.ResourceLookupContext;
import org.apache.ranger.services.gravitino.client.GravitinoHttpClient;
import org.apache.ranger.services.gravitino.client.GravitinoResourceManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

/**
 * RangerServiceGravitino - Ranger service implementation for Gravitino.
 * 
 * This class provides:
 * 1. Connection validation to Gravitino server
 * 2. Resource lookup for policy autocomplete in Ranger Admin UI
 * 3. Default policies for new Gravitino services
 */
public class RangerServiceGravitino extends RangerBaseService {
    private static final Logger LOG = LoggerFactory.getLogger(RangerServiceGravitino.class);
    
    // Resource names
    public static final String RESOURCE_METALAKE = "metalake";
    public static final String RESOURCE_CATALOG = "catalog";
    public static final String RESOURCE_SCHEMA = "schema";
    public static final String RESOURCE_TABLE = "table";
    public static final String RESOURCE_COLUMN = "column";
    public static final String RESOURCE_TOPIC = "topic";
    public static final String RESOURCE_FILESET = "fileset";
    public static final String RESOURCE_MODEL = "model";
    
    // Access types
    public static final String ACCESS_CREATE_CATALOG = "create_catalog";
    public static final String ACCESS_USE_CATALOG = "use_catalog";
    public static final String ACCESS_CREATE_SCHEMA = "create_schema";
    public static final String ACCESS_USE_SCHEMA = "use_schema";
    public static final String ACCESS_SELECT_TABLE = "select_table";
    public static final String ACCESS_MODIFY_TABLE = "modify_table";
    public static final String ACCESS_MANAGE_GRANTS = "manage_grants";
    
    public static final String WILDCARD = "*";
    
    public RangerServiceGravitino() {
        super();
    }
    
    @Override
    public void init(RangerServiceDef serviceDef, RangerService service) {
        super.init(serviceDef, service);
        LOG.info("Initializing RangerServiceGravitino for service: {}", service.getName());
    }

    @Override
    public Map<String, Object> validateConfig() throws Exception {
        Map<String, Object> ret = new HashMap<>();
        String serviceName = getServiceName();
        
        LOG.debug("==> RangerServiceGravitino.validateConfig() Service: {}", serviceName);

        if (configs != null) {
            Map<String, String> lookupConfigs = copyConfigsForLookup(configs);

            try {
                ret = GravitinoHttpClient.connectionTest(serviceName, lookupConfigs);
            } catch (HadoopException he) {
                LOG.error("Connection test failed for service: {}", serviceName, he);
                throw he;
            }
        }
        
        LOG.debug("<== RangerServiceGravitino.validateConfig() Response: {}", ret);
        return ret;
    }

    @Override
    public List<String> lookupResource(ResourceLookupContext context) throws Exception {
        List<String> ret = new ArrayList<>();
        String serviceName = getServiceName();
        String serviceType = getServiceType();
        Map<String, String> configs = getConfigs();
        
        LOG.debug("==> RangerServiceGravitino.lookupResource() Context: {}", context);

        Map<String, String> lookupConfigs = copyConfigsForLookup(configs);

        try {
            ret = GravitinoResourceManager.getGravitinoResources(serviceName, serviceType, lookupConfigs, context);
        } catch (Exception e) {
            LOG.error("Resource lookup failed for service: {}", serviceName, e);
            throw e;
        }
        
        LOG.debug("<== RangerServiceGravitino.lookupResource() Response size: {}", ret.size());
        return ret;
    }
    
    @Override
    public List<RangerPolicy> getDefaultRangerPolicies() throws Exception {
        LOG.debug("==> RangerServiceGravitino.getDefaultRangerPolicies()");
        
        List<RangerPolicy> ret = super.getDefaultRangerPolicies();
        
        // RangerBaseService.buildPolicyName emits "all - <resource>[, <resource>…]". Gravitino hierarchies always start at metalake.
        for (RangerPolicy defaultPolicy : ret) {
            String policyName = defaultPolicy.getName();
            if (isGeneratedAllPolicy(policyName) && lookUpUser != null && !lookUpUser.isEmpty()) {
                RangerPolicyItem lookupItem = new RangerPolicyItem();
                List<RangerPolicyItemAccess> lookupAccesses = new ArrayList<>();
                lookupAccesses.add(new RangerPolicyItemAccess(ACCESS_USE_CATALOG));
                lookupAccesses.add(new RangerPolicyItemAccess(ACCESS_USE_SCHEMA));
                lookupAccesses.add(new RangerPolicyItemAccess(ACCESS_SELECT_TABLE));
                lookupItem.setUsers(Collections.singletonList(lookUpUser));
                lookupItem.setAccesses(lookupAccesses);
                lookupItem.setDelegateAdmin(false);
                defaultPolicy.addPolicyItem(lookupItem);
            }
        }
        
        LOG.debug("<== RangerServiceGravitino.getDefaultRangerPolicies() count: {}", ret.size());
        return ret;
    }

    /**
     * True for names produced by {@code RangerBaseService.buildPolicyName} for a non-empty hierarchy:
     * {@code all - } plus resource names. A bare {@code all} is not generated for Gravitino.
     */
    private static boolean isGeneratedAllPolicy(String policyName) {
        return policyName != null && policyName.startsWith("all - ");
    }

    /**
     * Copy caller configs and ensure the password key exists.
     * Hadoop login treats a missing password as an error; OAuth configs
     * omit it. The original map is left unchanged so unmodifiable or
     * shared instances stay intact.
     *
     * @param configs service configs from Ranger; may be null
     * @return a mutable copy, or null when {@code configs} is null
     */
    private static Map<String, String> copyConfigsForLookup(
            final Map<String, String> configs) {
        if (configs == null) {
            return null;
        }
        Map<String, String> copy = new HashMap<>(configs);
        if (!copy.containsKey(HadoopConfigHolder.RANGER_LOGIN_PASSWORD)) {
            copy.put(HadoopConfigHolder.RANGER_LOGIN_PASSWORD, null);
        }
        return copy;
    }
}
