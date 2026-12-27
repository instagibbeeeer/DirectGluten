/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once
#include <limits>
#include "lazarus/core.hpp"
#include "velox/common/memory/Memory.h"
namespace lazarus {
// Compile this header inside the host Velox/Gluten build against its exact Velox revision.
// The pool must be a leaf pool whose lifetime covers published or in-flight blocks.
inline Allocator veloxAllocator(std::shared_ptr<facebook::velox::memory::MemoryPool> pool) {
  if (!pool)
    throw std::invalid_argument("null Velox memory pool");
  return [pool = std::move(pool)](size_t bytes) -> Allocation {
    if (!bytes || bytes > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))
      throw std::invalid_argument("invalid Velox allocation size");
    auto size = static_cast<int64_t>(bytes);
    void* data = pool->allocate(size);
    if (!data)
      throw std::bad_alloc();
    // Pool/shared owner extends across registration, publication and DMA lifetime.
    auto owner = std::shared_ptr<void>(data, [pool, size](void* p) { pool->free(p, size); });
    return {std::move(owner), data, bytes};
  };
}
} // namespace lazarus
