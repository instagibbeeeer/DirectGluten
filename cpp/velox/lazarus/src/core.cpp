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

#include "lazarus/core.hpp"
#include <cstdlib>
#include <cstring>
#include <new>
#include <utility>
namespace lazarus {
size_t BlockHash::operator()(const BlockId& b) const noexcept {
  size_t h = 0;
  for (uint64_t x : {b.shuffle, b.map, b.attempt, b.partition})
    h ^= std::hash<uint64_t>{}(x) + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
  return h;
}
std::shared_ptr<void> Budget::reserve(size_t bytes) {
  if (!bytes)
    throw std::invalid_argument("zero byte reservation");
  auto self = shared_from_this();
  // Allocate token before increment; gate its deleter until reservation succeeds.
  struct Ticket {
    std::shared_ptr<Budget> budget;
    size_t bytes{};
    ~Ticket() {
      if (bytes) {
        std::lock_guard<std::mutex> guard(budget->mu_);
        budget->used_ -= bytes;
      }
    }
  };
  auto ticket = std::make_shared<Ticket>();
  ticket->budget = std::move(self);
  {
    std::lock_guard<std::mutex> guard(mu_);
    if (bytes > limit_ - used_)
      throw std::runtime_error("registered-memory budget exhausted");
    used_ += bytes;
    ticket->bytes = bytes;
  }
  return ticket;
}
size_t Budget::used() const {
  std::lock_guard<std::mutex> guard(mu_);
  return used_;
}
Allocator alignedAllocator() {
  return [](size_t bytes) -> Allocation {
    void* p = nullptr;
    if (posix_memalign(&p, 4096, bytes) != 0)
      throw std::bad_alloc();
    return {std::shared_ptr<void>(p, std::free), p, bytes};
  };
}
Region::Region(
    Allocation a,
    std::shared_ptr<void> budget,
    std::shared_ptr<void> registration,
    uint32_t lkey,
    uint32_t rkey,
    bool exported)
    : budget_(std::move(budget)),
      allocation_(std::move(a)),
      registration_(std::move(registration)),
      lkey_(lkey),
      rkey_(rkey),
      exported_(exported) {
  if (!allocation_.owner || !allocation_.data || !allocation_.size)
    throw std::invalid_argument("invalid allocation");
}
RemoteRegion Region::remote() const {
  if (!exported_)
    throw std::logic_error("region not exported");
  return {static_cast<uint64_t>(reinterpret_cast<uintptr_t>(data())), rkey_, size()};
}
std::shared_ptr<Region> LocalMemory::allocate(size_t bytes, bool exportRead) {
  auto token = budget_->reserve(bytes);
  auto a = allocator_(bytes);
  if (a.size != bytes)
    throw std::runtime_error("allocator returned incorrect size");
  return std::make_shared<Region>(std::move(a), std::move(token), nullptr, 0, 0, exportRead);
}
} // namespace lazarus
