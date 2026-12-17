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

import org.apache.ranger.authorization.hadoop.config.RangerPluginConfig;
import org.apache.ranger.authorization.utils.JsonUtils;
import org.apache.ranger.audit.model.AuthzAuditEvent;
import org.apache.ranger.plugin.audit.RangerDefaultAuditHandler;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItem;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItemAccess;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItemRowFilterInfo;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyResource;
import org.apache.ranger.plugin.model.RangerPolicy.RangerRowFilterPolicyItem;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.policyengine.RangerAccessRequest;
import org.apache.ranger.plugin.policyengine.RangerAccessResult;
import org.apache.ranger.plugin.policyengine.RangerAccessResultProcessor;
import org.apache.ranger.plugin.policyengine.RangerPolicyEngine;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.apache.ranger.plugin.util.ServicePolicies;
import org.junit.Test;

import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Decisions of the Ranger checker for Pinot against in-memory (file-based style) policies of the pinot service-def. */
public class RangerPinotAccessCheckerTest {
    private static final String SERVICE = "pinotdev";

    @Test
    public void tableAccessFollowsPolicies() {
        RangerPinotAccessChecker checker = checker(policies(), 0, new Counting());

        assertTrue(table(checker, "alice", groups("analysts"), "default", "orders", "query"));
        assertTrue("no database = default", table(checker, "alice", groups("analysts"), null, "orders", "read_metadata"));
        assertFalse("other table", table(checker, "alice", groups("analysts"), "default", "customers", "query"));
        assertFalse("other access type", table(checker, "alice", groups("analysts"), "default", "orders", "manage_table"));
        assertFalse("no matching group", table(checker, "mallory", groups("guests"), "default", "orders", "query"));
        assertTrue("wildcard table", table(checker, "bob", groups(), "sales", "any_table", "query"));
        assertFalse("wildcard is per database", table(checker, "bob", groups(), "default", "orders", "query"));
    }

    @Test
    public void databaseAndClusterRequests() {
        RangerPinotAccessChecker checker = checker(policies(), 0, new Counting());

        assertTrue("database request matches database/* policy", checker.checkAccess("carol", groups(), PinotAccessChecker.RESOURCE_DATABASE, "sales", null, "manage_database", "a").getKey());
        assertFalse(checker.checkAccess("carol", groups(), PinotAccessChecker.RESOURCE_DATABASE, "default", null, "manage_database", "a").getKey());
        assertTrue("'all' implies every access type", checker.checkAccess("admin", groups(), PinotAccessChecker.RESOURCE_CLUSTER, null, null, "manage_cluster_config", "a").getKey());
        assertTrue(checker.checkAccess("admin", groups(), PinotAccessChecker.RESOURCE_CLUSTER, null, null, "manage_users", "a").getKey());
        assertFalse(checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_CLUSTER, null, null, "read_metadata", "a").getKey());
    }

    @Test
    public void reasonsNameThePolicyOrTheMissingGrant() {
        RangerPinotAccessChecker checker = checker(policies(), 0, new Counting());

        assertEquals("Ranger policy 1", checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "a").getValue());
        assertTrue(checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "x", "query", "a").getValue().startsWith("no Ranger policy allows query"));
        assertFalse("missing access type", checker.checkAccess("admin", groups(), PinotAccessChecker.RESOURCE_CLUSTER, null, null, null, "UnknownAction").getKey());
    }

    @Test
    public void rowFiltersComeFromRowFilterPolicies() {
        RangerPinotAccessChecker checker = checker(policies(), 0, new Counting());

        assertEquals(Collections.singletonList("region = 'south'"), checker.getRowFilters("alice", groups("analysts"), "default", "orders"));
        assertEquals(Collections.emptyList(), checker.getRowFilters("bob", groups(), "default", "orders"));
        assertEquals(Collections.emptyList(), checker.getRowFilters("alice", groups("analysts"), "default", "customers"));
    }

    @Test
    public void everyCachedDecisionIsAudited() {
        Counting                 audit   = new Counting();
        RangerPinotAccessChecker checker = checker(policies(), 60_000, audit);

        for (int i = 0; i < 3; i++) {
            assertTrue(table(checker, "alice", groups("analysts"), "default", "orders", "query"));
            assertFalse(table(checker, "alice", groups("analysts"), "default", "customers", "query"));
        }

        // Two evaluations, four from the cache: six decisions, six audit events, each for its own request
        assertEquals("every decision is audited, cached or not", 6, audit.count.get());
        assertEquals(Arrays.asList("action", "action", "action", "action", "action", "action"), audit.actions);
    }

    @Test
    public void rowFilterIsAuditedOnlyWhenAFilterApplies() {
        Counting                 audit   = new Counting();
        RangerPinotAccessChecker checker = checker(policies(), 0, audit);

        checker.getRowFilters("bob", groups(), "default", "orders");
        assertEquals("no row filter applies: nothing to audit, and not a denial", Collections.emptyList(), audit.actions);

        checker.getRowFilters("alice", groups("analysts"), "default", "orders");
        assertEquals(Collections.singletonList(RangerPinotAccessChecker.ACTION_ROW_FILTER), audit.actions);
    }

    @Test
    public void rowFiltersAreCachedAndEveryUseAudited() {
        Counting                 audit   = new Counting();
        CountingPlugin           plugin  = plugin(policies());
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin, audit, "pinot", 60_000);

        for (int i = 0; i < 3; i++) {
            assertEquals(Collections.singletonList("region = 'south'"), checker.getRowFilters("alice", groups("analysts"), "default", "orders"));
            assertEquals(Collections.emptyList(), checker.getRowFilters("bob", groups(), "default", "orders"));
        }

        assertEquals("one evaluation per user and table, then from the cache", 2, plugin.rowFilterEvaluations.get());
        // every request that got a filter is audited with the filter and its policy, cached or not; none without one
        assertEquals(Arrays.asList("alice region = 'south' policy 5", "alice region = 'south' policy 5", "alice region = 'south' policy 5"), audit.filters);
        assertEquals(3, audit.count.get());
    }

    @Test
    public void cachedRowFiltersAreKeptPerUserGroupsAndTable() {
        CountingPlugin           plugin  = plugin(policies());
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin, new Counting(), "pinot", 60_000);

        assertEquals(Collections.singletonList("region = 'south'"), checker.getRowFilters("alice", groups("analysts"), "default", "orders"));
        assertEquals("other table: not the cached filter", Collections.emptyList(), checker.getRowFilters("alice", groups("analysts"), "default", "customers"));
        assertEquals("other groups: not the cached filter", Collections.emptyList(), checker.getRowFilters("alice", groups(), "default", "orders"));
        assertEquals("other database", Collections.emptyList(), checker.getRowFilters("alice", groups("analysts"), "sales", "orders"));
        assertEquals(4, plugin.rowFilterEvaluations.get());
    }

    @Test
    public void rowFiltersEvaluatedEveryTimeWithoutCache() {
        CountingPlugin           plugin  = plugin(policies());
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin, new Counting(), "pinot", 0);

        checker.getRowFilters("alice", groups("analysts"), "default", "orders");
        checker.getRowFilters("alice", groups("analysts"), "default", "orders");
        assertEquals(2, plugin.rowFilterEvaluations.get());
    }

    @Test
    public void failsClosedWithoutPolicies() {
        RangerPinotAccessChecker checker = checker(Collections.<RangerPolicy>emptyList(), 0, new Counting());

        assertFalse(checker.checkAccess("admin", groups(), PinotAccessChecker.RESOURCE_CLUSTER, null, null, "manage_cluster_config", "a").getKey());
        assertFalse(table(checker, "alice", groups("analysts"), "default", "orders", "query"));
    }

    @Test
    public void decisionsAreCachedPerUserGroupsResourceAndAccess() {
        Counting                 audit   = new Counting();
        CountingPlugin           plugin  = plugin(policies());
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin, audit, "pinot", 60_000);

        table(checker, "alice", groups("analysts"), "default", "orders", "query");
        table(checker, "alice", groups("analysts"), "default", "orders", "query");
        assertEquals("second identical request answered from the cache", 1, plugin.evaluations.get());

        table(checker, "alice", groups("analysts", "other"), "default", "orders", "query");
        table(checker, "alice", groups("analysts"), "default", "orders", "read_metadata");
        assertEquals("different groups or access type: evaluated again", 3, plugin.evaluations.get());
        assertEquals("every decision audited, from the cache too", 4, audit.count.get());
    }

    @Test
    public void defaultAuditFilterSkipsAllowedMetadataReadsOnly() {
        Counting                 audit   = new Counting();
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin(policies(), defaultAuditFilters()), audit, "pinot", 0);

        // Pinot sends the fine-grained action as the action and the Ranger access type as the access type
        assertTrue(checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "read_metadata", "GetTable").getKey());
        assertTrue(checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "Query").getKey());
        assertFalse(checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "customers", "read_metadata", "GetSchema").getKey());
        assertEquals("allowed metadata read not audited; query and denial audited", Arrays.asList("GetTable=false", "Query=true", "GetSchema=true"), audit.audited);
    }

    @Test
    public void cachedAuditFlagIsKeptPerAction() {
        Counting                 audit   = new Counting();
        CountingPlugin           plugin  = plugin(policies(), "[ {'actions':['GetHealth'], 'isAudited': false} ]");
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin, audit, "pinot", 60_000);

        for (int i = 0; i < 2; i++) {
            checker.checkAccess("admin", groups(), PinotAccessChecker.RESOURCE_CLUSTER, null, null, "read_metadata", "GetHealth");
            checker.checkAccess("admin", groups(), PinotAccessChecker.RESOURCE_CLUSTER, null, null, "read_metadata", "GetInstance");
        }

        assertEquals("one evaluation per action, then from the cache", 2, plugin.evaluations.get());
        assertEquals("an action filter keeps its own flag for cached answers", Arrays.asList("GetHealth=false", "GetInstance=true", "GetHealth=false", "GetInstance=true"), audit.audited);
    }

    @Test
    public void cachedAnswersAuditTheSameResourceAsEvaluatedOnes() {
        Capturing                audit   = new Capturing();
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin(policies()), audit, "pinot", 60_000);

        for (int i = 0; i < 2; i++) { // evaluated, then from the cache
            table(checker, "alice", groups("analysts"), "default", "orders", "query");
            checker.getRowFilters("alice", groups("analysts"), "default", "orders");
            checker.checkAccess("admin", groups(), PinotAccessChecker.RESOURCE_CLUSTER, null, null, "manage_cluster_config", "a");
        }

        assertEquals(Arrays.asList("table default/orders", "table default/orders", "cluster pinot",
                "table default/orders", "table default/orders", "cluster pinot"), audit.resources);
    }

    @Test
    public void denialReasonNamesTheResourceBeforePoliciesArrive() {
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(new CountingPlugin(new RangerPluginConfig("pinot", SERVICE, "pinot", null, null, null)), null, "pinot", 0);

        assertEquals("no Ranger policy allows query on default/orders",
                checker.checkAccess("alice", groups(), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "Query").getValue());
    }

    @Test
    public void cachedDecisionsAreKeptPerResource() {
        RangerPinotAccessChecker checker = checker(policies(), 60_000, new Counting());

        // alice (analysts) may query default.orders but not default.customers; bob may query every table of sales
        assertTrue(table(checker, "alice", groups("analysts"), "default", "orders", "query"));
        assertFalse("not the cached decision of another table", table(checker, "alice", groups("analysts"), "default", "customers", "query"));
        assertTrue(table(checker, "bob", groups(), "sales", "orders", "query"));
        assertTrue(table(checker, "bob", groups(), "sales", "customers", "query"));
        assertFalse("other database", table(checker, "bob", groups(), "default", "orders", "query"));
        // a database request is matched by a table=* policy of that database, but not by one of another database
        assertTrue(checker.checkAccess("bob", groups(), PinotAccessChecker.RESOURCE_DATABASE, "sales", null, "query", "a").getKey());
        assertFalse("database request is not the table decision", checker.checkAccess("bob", groups(), PinotAccessChecker.RESOURCE_DATABASE, "default", null, "query", "a").getKey());
        assertFalse("cluster request is not the table decision", checker.checkAccess("bob", groups(), PinotAccessChecker.RESOURCE_CLUSTER, null, null, "query", "a").getKey());
        // and the same answers again from the cache
        assertTrue(table(checker, "alice", groups("analysts"), "default", "orders", "query"));
        assertFalse(table(checker, "alice", groups("analysts"), "default", "customers", "query"));
    }

    @Test
    public void rowFilteredUserIsDeniedTableDataOutsideTheBroker() {
        Recording                audit   = new Recording();
        RangerPinotAccessChecker checker = checker(policies(), 0, audit);

        // alice's access policy allows query and manage_segments on default.orders, and a row filter applies to her
        Map.Entry<Boolean, String> server   = checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "ServerDataAccess");
        Map.Entry<Boolean, String> download = checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "manage_segments", "DownloadSegment");

        assertFalse(server.getKey());
        assertFalse(download.getKey());
        assertTrue(server.getValue(), server.getValue().startsWith("row filters apply to this user on default/orders (Ranger policy 5)"));
        assertTrue(download.getValue(), download.getValue().endsWith("not with DownloadSegment"));
        // one audit per request, denied, naming the row filter policy and the reason; no row filter audit
        assertEquals(Arrays.asList("ServerDataAccess denied audited policy 5", "DownloadSegment denied audited policy 5"), audit.events);
        assertEquals(Arrays.asList(server.getValue(), download.getValue()), audit.reasons);
    }

    @Test
    public void unfilteredUserGetsTableDataOutsideTheBroker() {
        Recording                audit   = new Recording();
        RangerPinotAccessChecker checker = checker(policies(), 0, audit);

        assertEquals("Ranger policy 2", checker.checkAccess("bob", groups(), PinotAccessChecker.RESOURCE_TABLE, "sales", "orders", "query", "ServerDataAccess").getValue());
        assertFalse("no access policy: denied as before", checker.checkAccess("bob", groups(), PinotAccessChecker.RESOURCE_TABLE, "sales", "orders", "manage_segments", "DownloadSegment").getKey());
        assertEquals(Arrays.asList("ServerDataAccess allowed audited policy 2", "DownloadSegment denied audited policy -1"), audit.events);
    }

    @Test
    public void cachedDataAccessDecisionsAuditTheSameOutcome() {
        Recording                audit   = new Recording();
        CountingPlugin           plugin  = plugin(policies());
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin, audit, "pinot", 60_000);

        for (int i = 0; i < 3; i++) {
            assertFalse(checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "ServerDataAccess").getKey());
            assertTrue(checker.checkAccess("bob", groups(), PinotAccessChecker.RESOURCE_TABLE, "sales", "orders", "query", "ServerDataAccess").getKey());
        }

        assertEquals("evaluated once per user, then from the cache", 2, plugin.evaluations.get());
        assertEquals("row filters evaluated once per user, then from the cache", 2, plugin.rowFilterEvaluations.get());
        assertEquals(Arrays.asList("ServerDataAccess denied audited policy 5", "ServerDataAccess allowed audited policy 2",
                "ServerDataAccess denied audited policy 5", "ServerDataAccess allowed audited policy 2",
                "ServerDataAccess denied audited policy 5", "ServerDataAccess allowed audited policy 2"), audit.events);
        assertTrue(audit.reasons.get(4), audit.reasons.get(4).startsWith("row filters apply to this user"));
    }

    @Test
    public void otherActionsOfARowFilteredUserAreUnaffected() {
        Recording                audit   = new Recording();
        CountingPlugin           plugin  = plugin(policies());
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin, audit, "pinot", 0);

        assertTrue("queries go through the broker, which applies the filter", checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "Query").getKey());
        assertTrue(checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "manage_segments", "GetSegment").getKey());
        assertTrue("database request: no table rows", checker.checkAccess("bob", groups(), PinotAccessChecker.RESOURCE_DATABASE, "sales", null, "query", "ServerDataAccess").getKey());
        assertEquals("row filters not evaluated for other actions", 0, plugin.rowFilterEvaluations.get());
        assertEquals(Arrays.asList("Query allowed audited policy 1", "GetSegment allowed audited policy 1", "ServerDataAccess allowed audited policy 2"), audit.events);
    }

    @Test
    public void dataAccessIsDeniedWhenRowFiltersCannotBeRead() {
        Recording                audit   = new Recording();
        CountingPlugin           plugin  = plugin(policies());
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin, audit, "pinot", 60_000);

        plugin.failRowFilters = true;

        for (int i = 0; i < 2; i++) {
            Map.Entry<Boolean, String> ret = checker.checkAccess("bob", groups(), PinotAccessChecker.RESOURCE_TABLE, "sales", "orders", "query", "ServerDataAccess");

            assertFalse(ret.getKey());
            assertEquals("row filters could not be read", ret.getValue());
        }

        assertEquals("a failure is not cached", 2, plugin.rowFilterEvaluations.get());
        assertEquals(Arrays.asList("ServerDataAccess denied audited policy -1", "ServerDataAccess denied audited policy -1"), audit.events);

        plugin.failRowFilters = false;
        assertTrue(checker.checkAccess("bob", groups(), PinotAccessChecker.RESOURCE_TABLE, "sales", "orders", "query", "ServerDataAccess").getKey());
    }

    @Test
    public void rowFilterDenialIsAuditedWithTheDefaultAuditFilters() {
        Recording                audit   = new Recording();
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin(policies(), defaultAuditFilters()), audit, "pinot", 0);

        assertFalse(checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "read_metadata", "ServerDataAccess").getKey());
        assertEquals("a read_metadata denial is audited, unlike a read_metadata grant", Collections.singletonList("ServerDataAccess denied audited policy 5"), audit.events);
    }

    @Test
    public void rowFilterDenialCarriesItsReasonAsRequestData() {
        Events                   audit   = new Events();
        CountingPlugin           plugin  = plugin(policies());
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin, audit, "pinot", 60_000);

        String reason = null;

        for (int i = 0; i < 2; i++) { // evaluated, then from the cache
            reason = checker.checkAccess("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "ServerDataAccess").getValue();
            checker.checkAccess("bob", groups(), PinotAccessChecker.RESOURCE_TABLE, "sales", "orders", "query", "ServerDataAccess");
        }

        String denied  = "alice query ServerDataAccess table default/orders result=0 policy=5 data=" + reason;
        String allowed = "bob query ServerDataAccess table sales/orders result=1 policy=2 data=null";

        assertTrue(reason, reason.startsWith("row filters apply to this user on default/orders"));
        assertEquals(Arrays.asList(denied, allowed, denied, allowed), audit.events);

        audit.events.clear();
        plugin.failRowFilters = true;
        checker.checkAccess("bob", groups(), PinotAccessChecker.RESOURCE_TABLE, "sales", "web", "query", "ServerDataAccess");
        assertEquals(Collections.singletonList("bob query ServerDataAccess table sales/web result=0 policy=-1 data=row filters could not be read"), audit.events);
    }

    @Test
    public void refusalByPinotIsAuditedAsOneDenial() {
        Events                   audit   = new Events();
        CountingPlugin           plugin  = plugin(policies());
        RangerPinotAccessChecker checker = new RangerPinotAccessChecker(plugin, audit, "pinot", 0);
        String                   reason  = "row filters apply to table orders, which a query of logical table all_orders cannot apply";

        assertTrue("the access check allowed the query", table(checker, "alice", groups("analysts"), "default", "orders", "query"));
        audit.events.clear();

        checker.auditDenied("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "LogicalTableQuery", reason);

        // one Ranger audit event: denied, on the table, alice's row filter policy, Pinot's reason as request data
        // (the event's action field holds the access type, its access type field the action)
        assertEquals(Collections.singletonList("alice query LogicalTableQuery table default/orders result=0 policy=5 data=" + reason), audit.events);
        assertEquals("nothing is evaluated again", 1, plugin.evaluations.get());
    }

    @Test
    public void refusalByPinotWithoutRowFilterNamesNoPolicy() {
        Recording                audit   = new Recording();
        RangerPinotAccessChecker checker = checker(policies(), 0, audit);

        checker.auditDenied("bob", groups(), PinotAccessChecker.RESOURCE_TABLE, "sales", "orders", "query", "LogicalTableQuery", "refused");
        checker.auditDenied("bob", groups(), PinotAccessChecker.RESOURCE_TABLE, "sales", "orders", null, "LogicalTableQuery", null);

        assertEquals(Arrays.asList("LogicalTableQuery denied audited policy -1", "LogicalTableQuery denied audited policy -1"), audit.events);
        assertEquals(Arrays.asList("refused", "refused by Pinot"), audit.reasons);
    }

    @Test
    public void refusalByPinotFollowsTheAuditFilters() {
        Recording defaults = new Recording();

        new RangerPinotAccessChecker(plugin(policies(), defaultAuditFilters()), defaults, "pinot", 0)
                .auditDenied("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "read_metadata", "LogicalTableQuery", "refused");
        assertEquals("a denial is audited by the default filters, even for read_metadata", Collections.singletonList("LogicalTableQuery denied audited policy 5"), defaults.events);

        Recording filtered = new Recording();

        new RangerPinotAccessChecker(plugin(policies(), "[ {'actions':['LogicalTableQuery'], 'isAudited': false} ]"), filtered, "pinot", 0)
                .auditDenied("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "LogicalTableQuery", "refused");
        assertEquals(Collections.singletonList("LogicalTableQuery denied not-audited policy 5"), filtered.events);

        Events ranger = new Events();

        new RangerPinotAccessChecker(plugin(policies(), "[ {'users':['alice'], 'isAudited': false} ]"), ranger, "pinot", 0)
                .auditDenied("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "LogicalTableQuery", "refused");
        assertEquals("Ranger's audit handler writes nothing for a filtered-out denial", Collections.<String>emptyList(), ranger.events);
    }

    @Test
    public void refusalByPinotNeverThrows() {
        RangerAccessResultProcessor failing = new RangerAccessResultProcessor() {
            @Override
            public void processResult(RangerAccessResult result) {
                throw new IllegalStateException("audit store down");
            }

            @Override
            public void processResults(Collection<RangerAccessResult> results) {
                throw new IllegalStateException("audit store down");
            }
        };
        CountingPlugin plugin = plugin(policies());

        new RangerPinotAccessChecker(plugin, failing, "pinot", 0).auditDenied("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "LogicalTableQuery", "refused");

        plugin.failRowFilters = true;

        Recording audit = new Recording();

        new RangerPinotAccessChecker(plugin, audit, "pinot", 0).auditDenied("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "LogicalTableQuery", "refused");
        assertEquals("audited without the row filter policy when the row filters cannot be read", Collections.singletonList("LogicalTableQuery denied audited policy -1"), audit.events);
    }

    @Test
    public void checkerWithoutAuditDeniedDoesNothing() {
        // A plug-in built against the contract before auditDenied existed
        PinotAccessChecker old = new PinotAccessChecker() {
            @Override
            public void init(Map<String, String> settings) {
            }

            @Override
            public Map.Entry<Boolean, String> checkAccess(String user, Set<String> groups, String resourceType, String database, String table, String accessType, String action) {
                throw new AssertionError("not called");
            }

            @Override
            public List<String> getRowFilters(String user, Set<String> groups, String database, String table) {
                throw new AssertionError("not called");
            }

            @Override
            public void close() {
            }
        };

        old.auditDenied("alice", groups("analysts"), PinotAccessChecker.RESOURCE_TABLE, "default", "orders", "query", "LogicalTableQuery", "refused");
    }

    @Test
    public void shimForwardsAuditDenied() throws Exception {
        // Pinot finds the method on the shim class by reflection; inheriting the no-op default would drop every audit
        assertEquals(RangerPinotPlugin.class, RangerPinotPlugin.class.getMethod("auditDenied", String.class, Set.class, String.class, String.class, String.class, String.class, String.class, String.class).getDeclaringClass());
        assertEquals(RangerPinotAccessChecker.class, RangerPinotAccessChecker.class.getMethod("auditDenied", String.class, Set.class, String.class, String.class, String.class, String.class, String.class, String.class).getDeclaringClass());
    }

    @Test(expected = IllegalStateException.class)
    public void initNeedsTheRangerFilesOnTheClassPath() {
        new RangerPinotAccessChecker().init(Collections.<String, String>emptyMap());
    }

    @Test
    public void configFilesAreReadFromThePinotConfDirectory() throws Exception {
        java.nio.file.Path home = java.nio.file.Files.createTempDirectory("pinot-home");
        java.io.File      conf = new java.io.File(home.toFile(), "conf");

        conf.mkdirs();
        java.nio.file.Files.write(new java.io.File(conf, "ranger-pinot-security.xml").toPath(), "<configuration/>".getBytes(StandardCharsets.UTF_8));
        java.nio.file.Files.write(new java.io.File(conf, "pinot-broker.conf").toPath(), "x=y".getBytes(StandardCharsets.UTF_8));

        assertEquals(Collections.singletonList(new java.io.File(conf, "ranger-pinot-security.xml")), RangerPinotAccessChecker.pinotConfFiles(conf));
        assertEquals(Collections.emptyList(), RangerPinotAccessChecker.pinotConfFiles(null));
    }

    @Test
    public void serviceNameIsTakenFromTheConfDirectoryFiles() throws Exception {
        java.nio.file.Path conf = java.nio.file.Files.createTempDirectory("pinot-conf");
        java.io.File       file = new java.io.File(conf.toFile(), "ranger-pinot-security.xml");

        java.nio.file.Files.write(file.toPath(), ("<configuration><property><name>ranger.plugin.pinot.service.name</name>"
                + "<value>prod_pinot</value></property></configuration>").getBytes(StandardCharsets.UTF_8));

        try {
            new RangerPinotAccessChecker().init(Collections.singletonList(file));
            org.junit.Assert.fail("no policy URL configured");
        } catch (IllegalStateException e) {
            // the service name was found in the file; what is missing is the policy URL
            assertTrue(e.getMessage(), e.getMessage().startsWith("No Ranger Admin URL"));
        }
    }

    @Test(expected = IllegalArgumentException.class)
    public void kerberosNeedsPrincipalAndKeytab() {
        RangerPinotAccessChecker.enableKerberos(ugi("pinot@EXAMPLE.COM", null));
    }

    @Test(expected = IllegalStateException.class)
    public void kerberosRefusesAMissingKeytab() {
        RangerPinotAccessChecker.enableKerberos(ugi("pinot@EXAMPLE.COM", "/no/such/pinot.keytab"));
    }

    @Test
    public void noUgiSettingsMeansNoKerberos() {
        RangerPinotAccessChecker.enableKerberos(new org.apache.hadoop.conf.Configuration(false));
    }

    private static org.apache.hadoop.conf.Configuration ugi(String principal, String keytab) {
        org.apache.hadoop.conf.Configuration conf = new org.apache.hadoop.conf.Configuration(false);

        conf.set("ranger.plugin.pinot.ugi.initialize", "true");
        conf.set("ranger.plugin.pinot.ugi.login.type", "keytab");
        conf.set("ranger.plugin.pinot.ugi.keytab.principal", principal);

        if (keytab != null) {
            conf.set("ranger.plugin.pinot.ugi.keytab.file", keytab);
        }

        return conf;
    }

    // ---------------------------------------------------------------------------------------------------------------

    public static RangerServiceDef serviceDef() {
        InputStream in = RangerPinotAccessCheckerTest.class.getResourceAsStream("/service-defs/ranger-servicedef-pinot.json");

        return JsonUtils.jsonToObject(new InputStreamReader(in, StandardCharsets.UTF_8), RangerServiceDef.class);
    }

    private static boolean table(RangerPinotAccessChecker checker, String user, Set<String> groups, String database, String table, String accessType) {
        return checker.checkAccess(user, groups, PinotAccessChecker.RESOURCE_TABLE, database, table, accessType, "action").getKey();
    }

    private static Set<String> groups(String... groups) {
        return new HashSet<>(Arrays.asList(groups));
    }

    private static RangerPinotAccessChecker checker(List<RangerPolicy> policies, long cacheTtlMs, RangerAccessResultProcessor audit) {
        return new RangerPinotAccessChecker(plugin(policies), audit, "pinot", cacheTtlMs);
    }

    private static CountingPlugin plugin(List<RangerPolicy> policies) {
        return plugin(policies, null);
    }

    /** The default audit filters of the service definition, as Ranger Admin sets them on a new service. */
    static String defaultAuditFilters() {
        for (RangerServiceDef.RangerServiceConfigDef config : serviceDef().getConfigs()) {
            if (RangerPolicyEngine.PLUGIN_AUDIT_FILTER.equals(config.getName())) {
                return config.getDefaultValue();
            }
        }

        throw new AssertionError("no default audit filters in the service definition");
    }

    private static CountingPlugin plugin(List<RangerPolicy> policies, String auditFilters) {
        ServicePolicies servicePolicies = new ServicePolicies();

        if (auditFilters != null) {
            servicePolicies.setServiceConfig(Collections.singletonMap(RangerPolicyEngine.PLUGIN_AUDIT_FILTER, auditFilters));
        }

        servicePolicies.setServiceName(SERVICE);
        servicePolicies.setServiceDef(serviceDef());
        servicePolicies.setPolicies(policies);
        servicePolicies.setPolicyVersion(1L);

        CountingPlugin plugin = new CountingPlugin(new RangerPluginConfig("pinot", SERVICE, "pinot", null, null, null));

        plugin.setPolicies(servicePolicies); // policies as if downloaded; no Ranger Admin, no refresher

        return plugin;
    }

    /** Counts the access evaluations of the policy engine (decisions not taken from the cache). */
    static final class CountingPlugin extends RangerBasePlugin {
        final AtomicInteger evaluations          = new AtomicInteger();
        final AtomicInteger rowFilterEvaluations = new AtomicInteger();
        volatile boolean    failRowFilters;

        CountingPlugin(RangerPluginConfig config) {
            super(config);
        }

        @Override
        public RangerAccessResult isAccessAllowed(RangerAccessRequest request, RangerAccessResultProcessor processor) {
            evaluations.incrementAndGet();
            return super.isAccessAllowed(request, processor);
        }

        @Override
        public RangerAccessResult evalRowFilterPolicies(RangerAccessRequest request, RangerAccessResultProcessor processor) {
            rowFilterEvaluations.incrementAndGet();
            if (failRowFilters) {
                throw new IllegalStateException("row filter evaluation failed");
            }
            return super.evalRowFilterPolicies(request, processor);
        }
    }

    private static List<RangerPolicy> policies() {
        List<RangerPolicy> ret = new ArrayList<>();

        ret.add(access(1, resources("database", "default", "table", "orders"), Collections.<String>emptyList(), Collections.singletonList("analysts"), "query", "read_metadata", "manage_segments"));
        ret.add(access(2, resources("database", "sales", "table", "*"), Collections.singletonList("bob"), Collections.<String>emptyList(), "query"));
        ret.add(access(3, resources("database", "sales", "table", "*"), Collections.singletonList("carol"), Collections.<String>emptyList(), "manage_database"));
        ret.add(access(4, resources("cluster", "*"), Collections.singletonList("admin"), Collections.<String>emptyList(), "all"));

        RangerPolicy              rowFilter = new RangerPolicy();
        RangerRowFilterPolicyItem item      = new RangerRowFilterPolicyItem(new RangerPolicyItemRowFilterInfo("region = 'south'"), Collections.singletonList(new RangerPolicyItemAccess("query")), null, Collections.singletonList("analysts"), null, null, null);

        rowFilter.setId(5L);
        rowFilter.setService(SERVICE);
        rowFilter.setName("orders south");
        rowFilter.setPolicyType(RangerPolicy.POLICY_TYPE_ROWFILTER);
        rowFilter.setResources(resources("database", "default", "table", "orders"));
        rowFilter.setRowFilterPolicyItems(Collections.singletonList(item));
        ret.add(rowFilter);

        return ret;
    }

    private static RangerPolicy access(long id, Map<String, RangerPolicyResource> resources, List<String> users, List<String> groups, String... accesses) {
        RangerPolicy                 policy = new RangerPolicy();
        List<RangerPolicyItemAccess> list   = new ArrayList<>();

        for (String access : accesses) {
            list.add(new RangerPolicyItemAccess(access));
        }

        policy.setId(id);
        policy.setService(SERVICE);
        policy.setName("policy " + id);
        policy.setPolicyType(RangerPolicy.POLICY_TYPE_ACCESS);
        policy.setResources(resources);
        policy.setPolicyItems(Collections.singletonList(new RangerPolicyItem(list, users, groups, null, null, false)));

        return policy;
    }

    private static Map<String, RangerPolicyResource> resources(String... nameValues) {
        Map<String, RangerPolicyResource> ret = new HashMap<>();

        for (int i = 0; i < nameValues.length; i += 2) {
            ret.put(nameValues[i], new RangerPolicyResource(nameValues[i + 1]));
        }

        return ret;
    }

    /** Counts the decisions that reached Ranger (each is audited). */
    static final class Counting implements RangerAccessResultProcessor {
        final AtomicInteger count   = new AtomicInteger();
        final List<String>  actions = new CopyOnWriteArrayList<>();
        final List<String>  filters = new CopyOnWriteArrayList<>();
        final List<String>  audited = new CopyOnWriteArrayList<>();

        @Override
        public void processResult(RangerAccessResult result) {
            count.incrementAndGet();
            actions.add(result.getAccessRequest().getAction());
            audited.add(result.getAccessRequest().getAction() + "=" + result.getIsAudited());
            if (result.isRowFilterEnabled()) {
                filters.add(result.getAccessRequest().getUser() + " " + result.getFilterExpr() + " policy " + result.getPolicyId());
            }
        }

        @Override
        public void processResults(Collection<RangerAccessResult> results) {
            for (RangerAccessResult result : results) {
                processResult(result);
            }
        }
    }

    /** The results the audit handler receives: action, decision, audit flag, policy, and reason. */
    static final class Recording implements RangerAccessResultProcessor {
        final List<String> events  = new CopyOnWriteArrayList<>();
        final List<String> reasons = new CopyOnWriteArrayList<>();

        @Override
        public void processResult(RangerAccessResult result) {
            events.add(result.getAccessRequest().getAction() + (result.getIsAllowed() ? " allowed" : " denied") + (result.getIsAudited() ? " audited" : " not-audited") + " policy " + result.getPolicyId());
            reasons.add(result.getReason());
        }

        @Override
        public void processResults(Collection<RangerAccessResult> results) {
            for (RangerAccessResult result : results) {
                processResult(result);
            }
        }
    }

    /** Ranger's own audit handler, keeping the audit events it would write: user, access type, action, resource, result, policy, request data. */
    static final class Events extends RangerDefaultAuditHandler {
        final List<String> events = new CopyOnWriteArrayList<>();

        @Override
        public void logAuthzAudit(AuthzAuditEvent event) {
            events.add(event.getUser() + " " + event.getAction() + " " + event.getAccessType() + " " + event.getResourceType() + " " + event.getResourcePath()
                    + " result=" + event.getAccessResult() + " policy=" + event.getPolicyId() + " data=" + event.getRequestData());
        }
    }

    /** Ranger's own audit handler, keeping the audit events it would write (resource type and path). */
    static final class Capturing extends RangerDefaultAuditHandler {
        final List<String> resources = new CopyOnWriteArrayList<>();

        @Override
        public void logAuthzAudit(AuthzAuditEvent event) {
            resources.add(event.getResourceType() + " " + event.getResourcePath());
        }
    }
}
