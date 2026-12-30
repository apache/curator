/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */


package org.apache.curator.framework.recipes.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class TestSingleNodeCuratorCacheStorage {
    @Test
    void storesOnlyTheWatchedPath() {
        SingleNodeCuratorCacheStorage storage = new SingleNodeCuratorCacheStorage("/node");
        ChildData first = new ChildData("/node", null, new byte[] {1});
        ChildData second = new ChildData("/node", null, new byte[] {2});
        assertFalse(storage.put(first).isPresent());
        assertEquals(first, storage.put(second).get());
        assertEquals(1, storage.size());
        assertEquals(second, storage.stream().findFirst().get());
        assertFalse(storage.get("/other").isPresent());
        assertFalse(storage.remove("/other").isPresent());
        assertThrows(IllegalArgumentException.class, () -> storage.put(new ChildData("/other", null, null)));
        assertEquals(second, storage.remove("/node").get());
        assertFalse(storage.stream().findFirst().isPresent());
        storage.put(first);
        storage.clear();
        assertEquals(0, storage.size());
    }
}
