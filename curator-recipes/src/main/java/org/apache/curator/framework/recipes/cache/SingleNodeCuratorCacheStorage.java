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

import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/** Storage for a cache that watches exactly one path. */
class SingleNodeCuratorCacheStorage implements CuratorCacheStorage {
    private final String path;
    private final AtomicReference<ChildData> data = new AtomicReference<>();

    SingleNodeCuratorCacheStorage(String path) {
        this.path = path;
    }

    @Override
    public Optional<ChildData> put(ChildData value) {
        if (!path.equals(value.getPath())) {
            throw new IllegalArgumentException("Unexpected path: " + value.getPath());
        }
        return Optional.ofNullable(data.getAndSet(value));
    }

    @Override
    public Optional<ChildData> remove(String requestedPath) {
        return path.equals(requestedPath) ? Optional.ofNullable(data.getAndSet(null)) : Optional.empty();
    }

    @Override
    public Optional<ChildData> get(String requestedPath) {
        return path.equals(requestedPath) ? Optional.ofNullable(data.get()) : Optional.empty();
    }

    @Override
    public int size() {
        return data.get() == null ? 0 : 1;
    }

    @Override
    public Stream<ChildData> stream() {
        return Optional.ofNullable(data.get()).map(Stream::of).orElseGet(Stream::empty);
    }

    @Override
    public void clear() {
        data.set(null);
    }
}
