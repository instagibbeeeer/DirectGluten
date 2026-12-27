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
#include <vector>
#include "lazarus/core.hpp"
namespace lazarus {
constexpr size_t chunk = 1u << 20;
struct Peer {
  uint32_t ipv4;
  uint16_t port;
};
using Slabs = std::vector<std::shared_ptr<Region>>;
struct Slice {
  std::shared_ptr<Region> owner;
  size_t offset, bytes;
  const uint8_t* data() const {
    return static_cast<const uint8_t*>(owner->data()) + offset;
  }
};
class Runtime {
  struct Impl;
  std::unique_ptr<Impl> p;

 public:
  Runtime(Allocator alloc);
  ~Runtime();
  Peer local() const;
  uint64_t job() const;
  std::shared_ptr<Region> acquire();
  std::shared_ptr<Region> mapFile(const std::string&, size_t);
  void publish(uint64_t nonce, Slabs slabs, const std::string& path);
  void retire(uint64_t nonce);
  size_t sweep();
  Slice fetch(Peer peer, BlockId key, size_t bytes, Allocator fallback);
};
void shutdownRuntime();
bool enabled();
Runtime& runtime(Allocator alloc = {});
} // namespace lazarus
