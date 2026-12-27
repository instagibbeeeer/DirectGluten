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
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <unordered_map>

namespace lazarus {
struct BlockId {
  uint64_t shuffle{}, map{}, attempt{}, partition{};
  bool operator==(const BlockId& b) const noexcept {
    return shuffle == b.shuffle && map == b.map && attempt == b.attempt && partition == b.partition;
  }
};
struct BlockHash {
  size_t operator()(const BlockId& b) const noexcept;
};
class Budget : public std::enable_shared_from_this<Budget> {
  const size_t limit_;
  mutable std::mutex mu_;
  size_t used_{};

 public:
  explicit Budget(size_t limit) : limit_(limit) {}
  // Token releases the reservation only when its final owner disappears.
  std::shared_ptr<void> reserve(size_t bytes);
  size_t used() const;
  size_t limit() const noexcept {
    return limit_;
  }
};
struct Allocation {
  std::shared_ptr<void> owner;
  void* data{};
  size_t size{};
};
using Allocator = std::function<Allocation(size_t)>;
Allocator alignedAllocator();
struct RemoteRegion {
  uint64_t address{};
  uint32_t rkey{};
  uint64_t bytes{};
};
class Region {
  std::shared_ptr<void> budget_;
  Allocation allocation_;
  // Destroy registration before freeing allocation or returning budget.
  std::shared_ptr<void> registration_;
  uint32_t lkey_{}, rkey_{};
  bool exported_{};

 public:
  Region(
      Allocation allocation,
      std::shared_ptr<void> budget,
      std::shared_ptr<void> registration,
      uint32_t lkey,
      uint32_t rkey,
      bool exported);
  Region(const Region&) = delete;
  Region& operator=(const Region&) = delete;
  void* data() noexcept {
    return allocation_.data;
  }
  const void* data() const noexcept {
    return allocation_.data;
  }
  size_t size() const noexcept {
    return allocation_.size;
  }
  uint32_t lkey() const noexcept {
    return lkey_;
  }
  RemoteRegion remote() const;
};
class Memory {
 public:
  virtual ~Memory() = default;
  virtual std::shared_ptr<Region> allocate(size_t bytes, bool exportRead = false) = 0;
};
class LocalMemory final : public Memory {
  std::shared_ptr<Budget> budget_;
  Allocator allocator_;

 public:
  explicit LocalMemory(std::shared_ptr<Budget> budget, Allocator allocator = alignedAllocator())
      : budget_(std::move(budget)), allocator_(std::move(allocator)) {}
  std::shared_ptr<Region> allocate(size_t bytes, bool exportRead = false) override;
};
} // namespace lazarus
