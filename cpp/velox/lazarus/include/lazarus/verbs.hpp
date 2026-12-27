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
#include <infiniband/verbs.h>
#include <chrono>
#include "lazarus/core.hpp"
#include "lazarus/wire.hpp"
namespace lazarus {
struct VerbsDevice {
  ibv_context* context{};
  ibv_pd* pd{};
  ibv_port_attr portAttr{};
  ibv_gid gid{};
  uint8_t port{};
  int gidIndex{-1};
  VerbsDevice(const std::string& device, uint8_t port, int gidIndex);
  ~VerbsDevice();
  VerbsDevice(const VerbsDevice&) = delete;
  VerbsDevice& operator=(const VerbsDevice&) = delete;
};
class VerbsMemory final : public Memory {
  std::shared_ptr<VerbsDevice> device_;
  std::shared_ptr<Budget> budget_;
  Allocator allocator_;

 public:
  VerbsMemory(
      std::shared_ptr<VerbsDevice> device,
      std::shared_ptr<Budget> budget,
      Allocator allocator = alignedAllocator())
      : device_(std::move(device)), budget_(std::move(budget)), allocator_(std::move(allocator)) {}
  std::shared_ptr<Region> allocate(size_t bytes, bool exportRead = false) override;
};
class RcConnection {
  std::shared_ptr<VerbsDevice> device_;
  ibv_cq* cq_{};
  ibv_qp* qp_{};
  uint32_t psn_{};
  bool connected_{};
  void close() noexcept;

 public:
  explicit RcConnection(std::shared_ptr<VerbsDevice> device);
  ~RcConnection();
  RcConnection(const RcConnection&) = delete;
  RcConnection& operator=(const RcConnection&) = delete;
  wire::Endpoint endpoint() const;
  void connect(const wire::Endpoint& peer);
  // One in-flight RDMA READ at a time; thread-confined connection.
  void read(RemoteRegion remote, Region& local, std::chrono::milliseconds timeout = std::chrono::seconds(10));
};
} // namespace lazarus
