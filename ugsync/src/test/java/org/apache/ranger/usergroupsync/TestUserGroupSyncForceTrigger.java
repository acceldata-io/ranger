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

package org.apache.ranger.usergroupsync;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestUserGroupSyncForceTrigger {

    @TempDir
    File tempDir;

    @Test
    public void missingFileIsNotATrigger() {
        File missing = new File(tempDir, "missing-trigger");

        assertFalse(UserGroupSync.isFreshForceSyncTrigger(missing, 1_000L, Long.MIN_VALUE));
    }

    @Test
    public void sameSecondTouchAfterRestartIsATrigger() throws Exception {
        File trigger = new File(tempDir, "force-sync");
        assertTrue(trigger.createNewFile());
        long second = 1_700_000_000_000L;
        assertTrue(trigger.setLastModified(second));

        // Restart baseline is floored; mtime on a 1 s filesystem is the same second.
        long processedAt = second + 750L;

        assertTrue(UserGroupSync.isFreshForceSyncTrigger(trigger, processedAt, Long.MIN_VALUE));
    }

    @Test
    public void alreadyProcessedMtimeIsNotANewTrigger() throws Exception {
        File trigger = new File(tempDir, "force-sync");
        assertTrue(trigger.createNewFile());
        long second = 1_700_000_000_000L;
        assertTrue(trigger.setLastModified(second));

        assertFalse(UserGroupSync.isFreshForceSyncTrigger(trigger, second, second));
    }
}
