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
#include <arrow/io/interfaces.h>
#include <arrow/memory_pool.h>
#include "lazarus/runtime.hpp"
namespace lazarus::exchange {
class RdmaPartitionWriter final : public arrow::io::OutputStream {
  Runtime& rt;
  std::string path;
  Slabs blocks;
  int64_t total = 0;
  bool closed_ = false, committed = false, mapped = false;
  std::shared_ptr<arrow::io::OutputStream> file;
  arrow::Status spill();

 public:
  RdmaPartitionWriter(Runtime&, std::string);
  arrow::Status Write(const void*, int64_t) override;
  arrow::Status Close() override;
  bool closed() const override {
    return closed_;
  }
  arrow::Result<int64_t> Tell() const override {
    return total;
  }
  arrow::Status commit(std::vector<int64_t>& lengths);
};
std::shared_ptr<arrow::io::InputStream> resolve(
    std::shared_ptr<arrow::io::InputStream> input,
    Allocator alloc,
    arrow::MemoryPool* pool,
    Runtime* reader = nullptr);
} // namespace lazarus::exchange
