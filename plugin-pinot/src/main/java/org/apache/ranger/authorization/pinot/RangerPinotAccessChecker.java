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
package org.apache.ranger.authorization.pinot;

import org.apache.commons.lang.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ranger.authorization.hadoop.config.RangerPluginConfig;
import org.apache.ranger.plugin.audit.RangerDefaultAuditHandler;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.policyengine.RangerAccessRequestImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResourceImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResult;
import org.apache.ranger.plugin.policyengine.RangerAccessResultProcessor;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Decides Pinot requests with the policies of a Ranger service of type {@code pinot}, and supplies Ranger row filters.
 *
 * <p>Resources: {@code cluster} for requests that name no table or database, {@code database} for database requests, {@code database} +
 * {@code table} for table requests (raw table name, {@code default} database when the table has none). The access
 * type is the one Pinot assigns to the request's action. Users and groups come from Pinot's authentication method;
 * Ranger can add its own groups ({@code ranger.plugin.pinot.use.rangerGroups}).
 *
 * <p>Configuration: only the usual Ranger plug-in files, from the class path and from the conf directory of the Pinot
 * installation the plug-in is installed in (see {@link #installationConfDir}) - {@code ranger-pinot-security.xml}
 * ({@code ranger.plugin.pinot.service.name}, {@code .policy.rest.url}, {@code .policy.cache.dir},
 * {@code .policy.pollIntervalMs}, {@code .access.cluster.name} (value of the cluster resource, default {@code pinot};
 * policies normally use {@code *}), {@code .ugi.*} (Kerberos, see {@link #enableKerberos}),
 * {@code .decision.cache.ttl.ms} (how long a decision, and a table's row filter, is reused for the same user, groups,
 * resource and access type; default 5000, 0 disables; a reused decision or row filter is audited like an evaluated
 * one, so the audit shows every request), {@code .decision.cache.max.entries} (default 100000, for each of the two
 * caches)), {@code ranger-pinot-audit.xml} and {@code ranger-policymgr-ssl.xml}, written when the plug-in is enabled
 * for Pinot. Pinot passes no settings.
 *
 * <p>Row filters and table data outside the broker: {@link #ACTION_SERVER_DATA_ACCESS} and {@link #ACTION_DOWNLOAD_SEGMENT} on a
 * table hand out its rows without a broker query, so without its row filters. They are denied, and audited as denied,
 * to a user with a row filter on the table, whatever the access policies allow; an error reading the row filters
 * denies as well.
 *
 * <p>Requests Pinot refuses itself after the access check allowed them (a logical table query when row filters apply to
 * a table behind it) are audited as denied through {@link #auditDenied}, with Pinot's reason.
 *
 * <p>Fails closed: until policies are downloaded (and with no policy cache from an earlier run) every request is
 * denied. When Ranger Admin is unreachable the plug-in keeps enforcing the policies it has, from memory or from its
 * cache directory. Thread-safe after {@link #init}.
 */
public class RangerPinotAccessChecker implements PinotAccessChecker {
    private static final Logger LOG = LoggerFactory.getLogger(RangerPinotAccessChecker.class);

    public static final String SERVICE_TYPE      = "pinot";
    public static final String RESOURCE_CLUSTER  = "cluster";
    public static final String RESOURCE_DB       = "database";
    public static final String RESOURCE_TBL      = "table";
    public static final String ACCESS_QUERY      = "query";
    /** The action of row filter audits, as in the Hive plug-in. */
    public static final String ACTION_ROW_FILTER = "ROW_FILTER";
    public static final String DEFAULT_DATABASE  = "default";
    /** Pinot actions that hand out a table's rows without a broker query, so without its row filters. */
    public static final String ACTION_SERVER_DATA_ACCESS = "ServerDataAccess";
    public static final String ACTION_DOWNLOAD_SEGMENT   = "DownloadSegment";

    /** Suffixes of the decision cache settings under ranger.plugin.pinot (ranger-pinot-security.xml). */
    public static final String DECISION_CACHE_TTL_MS      = ".decision.cache.ttl.ms";
    public static final String DECISION_CACHE_MAX_ENTRIES = ".decision.cache.max.entries";

    private RangerBasePlugin            plugin;
    private RangerAccessResultProcessor auditHandler;
    private String                      clusterName;
    private long                        cacheTtlMs;
    private int                         cacheMaxEntries;

    private final ConcurrentHashMap<String, CachedDecision>  cache           = new ConcurrentHashMap<>();
    // Row filters of a table for a user and groups: evaluated on every query otherwise (the broker asks once per query)
    private final ConcurrentHashMap<String, CachedRowFilter> rowFilterCache = new ConcurrentHashMap<>();

    public RangerPinotAccessChecker() {
    }

    /** For tests: use an already initialised plug-in. */
    RangerPinotAccessChecker(RangerBasePlugin plugin, RangerAccessResultProcessor auditHandler, String clusterName, long cacheTtlMs) {
        this.plugin          = plugin;
        this.auditHandler    = auditHandler;
        this.clusterName     = clusterName;
        this.cacheTtlMs      = cacheTtlMs;
        this.cacheMaxEntries = 100_000;
    }

    @Override
    public void init(Map<String, String> settings) {
        // Everything comes from the Ranger plug-in files (ranger-pinot-security.xml, ranger-pinot-audit.xml,
        // ranger-policymgr-ssl.xml), written when the plug-in is enabled; Pinot only selects the mode
        init(pinotConfFiles(installationConfDir()));
    }

    void init(List<File> confFiles) {
        RangerPluginConfig pluginConfig = new RangerPluginConfig(SERVICE_TYPE, null, SERVICE_TYPE, null, null, confFiles, null);
        String             prefix       = pluginConfig.getPropertyPrefix();
        String             policyUrl    = pluginConfig.get(prefix + ".policy.rest.url");

        if (StringUtils.isBlank(pluginConfig.getServiceName())) {
            throw new IllegalStateException("No Ranger service name: ranger-pinot-security.xml with " + prefix + ".service.name is not on the class path");
        }

        if (StringUtils.isBlank(policyUrl)) {
            throw new IllegalStateException("No Ranger Admin URL: set " + prefix + ".policy.rest.url in ranger-pinot-security.xml");
        }

        clusterName     = StringUtils.defaultIfBlank(pluginConfig.getClusterName(), "pinot").trim();
        cacheTtlMs      = pluginConfig.getLong(prefix + DECISION_CACHE_TTL_MS, 5000L);
        cacheMaxEntries = pluginConfig.getInt(prefix + DECISION_CACHE_MAX_ENTRIES, 100_000);

        enableKerberos(pluginConfig);

        RangerBasePlugin basePlugin = new RangerBasePlugin(pluginConfig);

        basePlugin.init();

        plugin       = basePlugin;
        auditHandler = new RangerDefaultAuditHandler(pluginConfig);

        LOG.info("Ranger authorization for Pinot ready: service={}, policy URL={}, cluster resource={}, decision cache={} ms", pluginConfig.getServiceName(), policyUrl, clusterName, cacheTtlMs);
    }

    static final String[] CONFIG_FILES = {"ranger-pinot-security.xml", "ranger-pinot-audit.xml", "ranger-policymgr-ssl.xml"};

    /**
     * The conf directory of the Pinot installation this plug-in is installed in: the plug-in lives in
     * {@code <Pinot home>/lib/ranger-pinot-plugin-impl/}, the files written when the plug-in is enabled in
     * {@code <Pinot home>/conf/}, which is not on Pinot's class path. Null when the location cannot be determined.
     */
    static File installationConfDir() {
        try {
            File jar = new File(RangerPinotAccessChecker.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            File lib = jar.getParentFile() != null ? jar.getParentFile().getParentFile() : null;

            return lib != null && lib.getParentFile() != null ? new File(lib.getParentFile(), "conf") : null;
        } catch (Exception e) {
            LOG.debug("Cannot determine the Pinot installation directory", e);

            return null;
        }
    }

    /** The Ranger plug-in files present in the directory, in addition to those on the class path. */
    static List<File> pinotConfFiles(File confDir) {
        List<File> ret = new ArrayList<>();

        if (confDir != null) {
            for (String name : CONFIG_FILES) {
                File file = new File(confDir, name);

                if (file.isFile()) {
                    ret.add(file);
                }
            }
        }

        LOG.info("Ranger plug-in for Pinot configuration: class path{}", ret.isEmpty() ? "" : " and " + ret);

        return ret;
    }

    /**
     * On a Kerberos cluster Ranger Admin refuses unauthenticated policy downloads. The standard Ranger settings
     * {@code ranger.plugin.pinot.ugi.initialize=true}, {@code .ugi.login.type=keytab}, {@code .ugi.keytab.principal}
     * and {@code .ugi.keytab.file} make the base plug-in log in from the keytab; that login only takes effect when
     * Hadoop security is on, which Pinot (unlike Hadoop services) has no core-site.xml for, so it is switched on here.
     * This only affects the plug-in's own Hadoop classes, which its class loader keeps apart from Pinot's.
     */
    static void enableKerberos(Configuration pluginConfig) {
        String prefix = "ranger.plugin." + SERVICE_TYPE + ".ugi";

        if (!pluginConfig.getBoolean(prefix + ".initialize", false) || !"keytab".equalsIgnoreCase(pluginConfig.get(prefix + ".login.type"))) {
            return;
        }

        String keytab = StringUtils.trimToNull(pluginConfig.get(prefix + ".keytab.file"));

        if (keytab == null || StringUtils.isBlank(pluginConfig.get(prefix + ".keytab.principal"))) {
            throw new IllegalArgumentException("Set " + prefix + ".keytab.principal and " + prefix + ".keytab.file in ranger-pinot-security.xml");
        }

        if (!new File(keytab).canRead()) {
            throw new IllegalStateException("Kerberos keytab " + keytab + " is missing or not readable by the Pinot user");
        }

        Configuration conf = new Configuration();

        conf.set(CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTHENTICATION, "kerberos");
        UserGroupInformation.setConfiguration(conf);
    }

    @Override
    public Map.Entry<Boolean, String> checkAccess(String user, Set<String> groups, String resourceType, String database, String table, String accessType, String action) {
        if (StringUtils.isEmpty(accessType)) {
            return decision(false, "no Ranger access type for action " + action);
        }

        RangerAccessResourceImpl resource = resource(resourceType, database, table);
        String                   key      = cacheTtlMs > 0 ? cacheKey(user, groups, resourceType, database, table, accessType, action) : null;

        if (key != null) {
            CachedDecision cached = cache.get(key);

            if (cached != null && cached.expiresAt > System.currentTimeMillis()) {
                audit(cached.result, request(user, groups, resource, accessType, action));
                return cached.decision;
            }
        }

        RangerAccessRequestImpl    request = request(user, groups, resource, accessType, action);
        boolean                    exposes = exposesRows(resourceType, action);
        // An action that hands out rows is audited only once its row filters are known: allowed by the access policies
        // is not the outcome when a row filter applies
        RangerAccessResult         result  = plugin.isAccessAllowed(request, exposes ? null : auditHandler);
        Map.Entry<Boolean, String> ret;

        if (result != null && result.getIsAllowed()) {
            ret = decision(true, "Ranger policy " + result.getPolicyId());
        } else {
            ret = decision(false, "no Ranger policy allows " + accessType + " on " + describe(resource, resourceType, database, table));
        }

        if (exposes) {
            if (ret.getKey()) {
                RangerAccessResult rowFilter;

                try {
                    rowFilter = rowFilter(user, groups, database, table).applied;
                } catch (RuntimeException e) {
                    // Fails closed, like a missing decision; not cached, the next request evaluates again
                    LOG.error("Reading the row filters of user {} on {} failed; denying {}", user, describe(resource, resourceType, database, table), action, e);

                    RangerAccessResult denied = deniedByRowFilter(request, result, null, "row filters could not be read");

                    processResult(denied);

                    return decision(false, denied.getReason());
                }

                if (rowFilter != null) {
                    result = deniedByRowFilter(request, result, rowFilter, "row filters apply to this user on " + describe(resource, resourceType, database, table)
                            + " (Ranger policy " + rowFilter.getPolicyId() + "): its data can only be read through a broker query, not with " + action);
                    ret    = decision(false, result.getReason());
                }
            }

            processResult(result);
        }

        if (key != null) {
            if (cache.size() >= cacheMaxEntries) {
                cache.clear();
            }

            cache.put(key, new CachedDecision(ret, result, System.currentTimeMillis() + cacheTtlMs));
        }

        return ret;
    }

    @Override
    public List<String> getRowFilters(String user, Set<String> groups, String database, String table) {
        RowFilter rowFilter = rowFilter(user, groups, database, table);

        // Audited only when a row filter applies, like Hive: without one the result reads "not allowed", which an
        // audit would show as a denied query although the access check allowed it
        if (rowFilter.applied != null) {
            if (rowFilter.fromCache) { // audited for this request, as when evaluated
                auditRowFilter(rowFilter.applied, request(user, groups, resource(RESOURCE_TABLE, database, table), ACCESS_QUERY, ACTION_ROW_FILTER));
            } else {
                processResult(rowFilter.applied);
            }
        }

        return rowFilter.filters;
    }

    /**
     * Audits a request Pinot refused after {@link #checkAccess} allowed it (e.g. a logical table query refused because
     * row filters apply to a table behind it): one denied audit event with Pinot's reason, naming the row filter policy
     * of the user on the table when there is one (else policy -1), subject to the audit filters like any denial. The
     * reason is the result's reason and the event's request data.
     * Nothing is decided or cached here; errors are logged, never thrown, as the request is refused either way.
     */
    @Override
    public void auditDenied(String user, Set<String> groups, String resourceType, String database, String table, String accessType, String action, String reason) {
        try {
            RangerAccessResourceImpl resource = resource(resourceType, database, table);
            RangerAccessRequestImpl  request  = request(user, groups, resource, StringUtils.defaultIfEmpty(accessType, ACCESS_QUERY), action);
            RangerAccessResult       denied   = new RangerAccessResult(RangerPolicy.POLICY_TYPE_ACCESS, plugin.getServiceName(), plugin.getServiceDef(), request);
            RangerAccessResult       filter   = null;
            String                   why      = StringUtils.defaultIfBlank(reason, "refused by Pinot");

            if (RESOURCE_TABLE.equals(resourceType)) {
                try {
                    filter = rowFilter(user, groups, database, table).applied;
                } catch (RuntimeException e) { // only names the policy in the audit
                    LOG.debug("Reading the row filters of user {} on {} failed", user, describe(resource, resourceType, database, table), e);
                }
            }

            processResult(denied(denied, filter, why));
        } catch (RuntimeException e) {
            LOG.warn("Failed to audit the refusal of {} on {} {} for user {}: {}", action, resourceType, table != null ? database + "/" + table : database, user, reason, e);
        }
    }

    /** The row filters of the table for the user and groups, from the cache or evaluated (and cached); not audited. */
    private RowFilter rowFilter(String user, Set<String> groups, String database, String table) {
        String key = cacheTtlMs > 0 ? cacheKey(user, groups, RESOURCE_TABLE, database, table, ACCESS_QUERY, ACTION_ROW_FILTER) : null;

        if (key != null) {
            CachedRowFilter cached = rowFilterCache.get(key);

            if (cached != null && cached.expiresAt > System.currentTimeMillis()) {
                return new RowFilter(cached.filters, cached.result, true);
            }
        }

        RangerAccessResourceImpl resource = resource(RESOURCE_TABLE, database, table);
        RangerAccessResult       result   = plugin.evalRowFilterPolicies(request(user, groups, resource, ACCESS_QUERY, ACTION_ROW_FILTER), null);
        List<String>             ret;
        RangerAccessResult       applied  = null;

        if (result != null && result.isRowFilterEnabled() && StringUtils.isNotBlank(result.getFilterExpr())) {
            ret     = Collections.singletonList(result.getFilterExpr());
            applied = result;
        } else {
            ret = Collections.emptyList();
        }

        if (key != null) {
            if (rowFilterCache.size() >= cacheMaxEntries) {
                rowFilterCache.clear();
            }

            rowFilterCache.put(key, new CachedRowFilter(ret, applied, System.currentTimeMillis() + cacheTtlMs));
        }

        return new RowFilter(ret, applied, false);
    }

    /**
     * Whether the action hands out a table's rows without a broker query, where row filters cannot be applied: a
     * segment download from the controller ({@link #ACTION_DOWNLOAD_SEGMENT}) or a data access on a server
     * ({@link #ACTION_SERVER_DATA_ACCESS}).
     */
    static boolean exposesRows(String resourceType, String action) {
        return RESOURCE_TABLE.equals(resourceType) && (ACTION_SERVER_DATA_ACCESS.equals(action) || ACTION_DOWNLOAD_SEGMENT.equals(action));
    }

    /**
     * The access policies' result for the request, turned into a denial because of a row filter (or because the row
     * filters could not be read, {@code rowFilter} null). Audited by the audit filters like any denial.
     */
    private RangerAccessResult deniedByRowFilter(RangerAccessRequestImpl request, RangerAccessResult allowed, RangerAccessResult rowFilter, String reason) {
        RangerAccessResult ret = new RangerAccessResult(RangerPolicy.POLICY_TYPE_ACCESS, allowed.getServiceName(), allowed.getServiceDef(), request);

        ret.setAccessResultFrom(allowed);

        return denied(ret, rowFilter, reason);
    }

    /**
     * The result marked denied with the reason (also the request data of its audit event), naming the row filter
     * policy (or policy -1 when {@code rowFilter} is null), its audit flag set by the audit filters.
     */
    private RangerAccessResult denied(RangerAccessResult ret, RangerAccessResult rowFilter, String reason) {
        ret.setIsAllowed(false);
        ret.setReason(reason);

        // The audit event has no reason field: its request data (shown with the event in Ranger Admin) carries it
        if (ret.getAccessRequest() instanceof RangerAccessRequestImpl) {
            ((RangerAccessRequestImpl) ret.getAccessRequest()).setRequestData(reason);
        }

        if (rowFilter != null) { // the audit names the policy that caused the denial
            ret.setPolicyId(rowFilter.getPolicyId());
            ret.setPolicyVersion(rowFilter.getPolicyVersion());
        } else {
            ret.setPolicyId(-1);
            ret.setPolicyVersion(null);
        }

        // A denial is audited unless an audit filter says otherwise ({'accessResult': 'DENIED', ...})
        ret.setIsAudited(true);
        ret.setIsAuditedDetermined(false);
        plugin.evalAuditPolicies(ret);

        return ret;
    }

    private void processResult(RangerAccessResult result) {
        if (auditHandler != null && result != null) {
            auditHandler.processResult(result);
        }
    }

    @Override
    public void close() {
        cache.clear();
        rowFilterCache.clear();

        if (plugin != null) {
            plugin.cleanup();
        }
    }

    RangerAccessResourceImpl resource(String resourceType, String database, String table) {
        RangerAccessResourceImpl resource = new RangerAccessResourceImpl();
        String                   db       = StringUtils.defaultIfBlank(database, DEFAULT_DATABASE);

        if (RESOURCE_TABLE.equals(resourceType)) {
            resource.setValue(RESOURCE_DB, db);
            resource.setValue(RESOURCE_TBL, table);
        } else if (RESOURCE_DATABASE.equals(resourceType)) {
            resource.setValue(RESOURCE_DB, db);
        } else {
            resource.setValue(RESOURCE_CLUSTER, clusterName);
        }

        // The audit record takes its resource type and path from the resource (getLeafName, getAsString), which need
        // the service definition. The policy engine sets it when it evaluates; answers from the caches skip that, so
        // every resource carries it from the start
        RangerServiceDef serviceDef = plugin != null ? plugin.getServiceDef() : null;

        if (serviceDef != null) {
            resource.setServiceDef(serviceDef);
        }

        return resource;
    }

    /** The resource as Ranger names it, or from the request's own values before any policies were downloaded. */
    private String describe(RangerAccessResourceImpl resource, String resourceType, String database, String table) {
        String ret = resource.getAsString();

        if (ret == null) {
            String db = StringUtils.defaultIfBlank(database, DEFAULT_DATABASE);

            ret = RESOURCE_TABLE.equals(resourceType) ? db + "/" + table : RESOURCE_DATABASE.equals(resourceType) ? db : clusterName;
        }

        return ret;
    }

    /** The cached result's service definition on the request's resource when the plug-in has none (no policies yet). */
    private static void withServiceDef(RangerAccessRequestImpl request, RangerAccessResult cached) {
        if (request.getResource() instanceof RangerAccessResourceImpl && cached.getServiceDef() != null) {
            RangerAccessResourceImpl resource = (RangerAccessResourceImpl) request.getResource();

            if (resource.getServiceDef() == null) {
                resource.setServiceDef(cached.getServiceDef());
            }
        }
    }

    private RangerAccessRequestImpl request(String user, Set<String> groups, RangerAccessResourceImpl resource, String accessType, String action) {
        RangerAccessRequestImpl ret = new RangerAccessRequestImpl(resource, accessType, user, groups, null);

        ret.setAction(action != null ? action : accessType);
        ret.setAccessTime(new Date());
        ret.setClusterName(plugin.getClusterName());

        return ret;
    }

    private static Map.Entry<Boolean, String> decision(boolean allowed, String reason) {
        return new AbstractMap.SimpleImmutableEntry<>(allowed, reason);
    }

    // From the request's own values: RangerAccessResourceImpl.getAsString() is null until the policy engine has set
    // the service definition on the resource, i.e. before the first evaluation, which would make every resource share
    // one key. The action is part of the key: the decision depends only on the access type, but audit filters can be
    // written on actions, and a cached result carries its audit flag to the requests it answers
    private String cacheKey(String user, Set<String> groups, String resourceType, String database, String table, String accessType, String action) {
        Set<String> sorted = groups != null ? new TreeSet<>(groups) : Collections.<String>emptySet();
        String      target;

        if (RESOURCE_TABLE.equals(resourceType)) {
            target = "table:" + StringUtils.defaultIfBlank(database, DEFAULT_DATABASE) + '\u0000' + table;
        } else if (RESOURCE_DATABASE.equals(resourceType)) {
            target = "database:" + StringUtils.defaultIfBlank(database, DEFAULT_DATABASE);
        } else {
            target = "cluster:" + clusterName;
        }

        return user + '\u0000' + sorted + '\u0000' + target + '\u0000' + accessType + '\u0000' + StringUtils.defaultString(action, accessType);
    }


    // A decision taken from the cache is audited like an evaluated one: the cached result (decision, policy, audit
    // flags) for the new request (time, user, action). Without it the audit would only show one decision per cache
    // entry and lifetime.
    private void audit(RangerAccessResult cached, RangerAccessRequestImpl request) {
        if (auditHandler == null || cached == null) {
            return;
        }

        withServiceDef(request, cached);

        // A denial's reason travels as request data (see denied)
        if (cached.getAccessRequest() != null && cached.getAccessRequest().getRequestData() != null) {
            request.setRequestData(cached.getAccessRequest().getRequestData());
        }

        RangerAccessResult replay = new RangerAccessResult(cached.getPolicyType(), cached.getServiceName(), cached.getServiceDef(), request);

        replay.setAccessResultFrom(cached);
        replay.setAuditResultFrom(cached);
        auditHandler.processResult(replay);
    }

    // A row filter taken from the cache is audited like an evaluated one, with its filter expression
    private void auditRowFilter(RangerAccessResult cached, RangerAccessRequestImpl request) {
        if (auditHandler == null) {
            return;
        }

        withServiceDef(request, cached);

        RangerAccessResult replay = new RangerAccessResult(cached.getPolicyType(), cached.getServiceName(), cached.getServiceDef(), request);

        replay.setAccessResultFrom(cached);
        replay.setAuditResultFrom(cached);
        replay.setFilterExpr(cached.getFilterExpr());
        auditHandler.processResult(replay);
    }

    private static final class RowFilter {
        final List<String>       filters;
        final RangerAccessResult applied; // the evaluation that found a filter, null when none applies
        final boolean            fromCache;

        RowFilter(List<String> filters, RangerAccessResult applied, boolean fromCache) {
            this.filters   = filters;
            this.applied   = applied;
            this.fromCache = fromCache;
        }
    }

    private static final class CachedRowFilter {
        final List<String>       filters;
        final RangerAccessResult result; // the evaluation that found a filter, null when none applies
        final long               expiresAt;

        CachedRowFilter(List<String> filters, RangerAccessResult result, long expiresAt) {
            this.filters   = filters;
            this.result    = result;
            this.expiresAt = expiresAt;
        }
    }

    private static final class CachedDecision {
        final Map.Entry<Boolean, String> decision;
        final RangerAccessResult         result;
        final long                       expiresAt;

        CachedDecision(Map.Entry<Boolean, String> decision, RangerAccessResult result, long expiresAt) {
            this.decision  = decision;
            this.result    = result;
            this.expiresAt = expiresAt;
        }
    }
}
