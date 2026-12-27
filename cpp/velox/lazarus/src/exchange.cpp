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

#include "lazarus/exchange.hpp"
#include <arpa/inet.h>
#include <arrow/buffer.h>
#include <arrow/io/buffered.h>
#include <arrow/io/file.h>
#include <sys/random.h>
#include <unistd.h>
#include <zlib.h>
#include <algorithm>
#include <array>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include "lazarus/wire.hpp"

namespace lazarus::exchange {
namespace {
constexpr size_t frame = 56;
constexpr char magic[] = "LZVHASH5";
void check(bool yes, const char* why) {
  if (!yes)
    throw std::runtime_error(why);
}
uint32_t checksum(const void* ptr, size_t n) {
  return ::crc32(0, static_cast<const Bytef*>(ptr), n);
}
wire::Bytes pack(Peer c, BlockId id, uint32_t n, uint32_t crc, bool last) {
  wire::Bytes b(magic, magic + 8);
  wire::put(b, c.ipv4, 4);
  wire::put(b, c.port, 4);
  auto key = wire::key(id);
  b.insert(b.end(), key.begin(), key.end());
  wire::put(b, n | (last ? 0x80000000u : 0u), 4);
  wire::put(b, crc, 4);
  return b;
}
class Reader final : public arrow::io::InputStream {
  std::shared_ptr<arrow::io::InputStream> source_;
  Allocator alloc_;
  arrow::MemoryPool* pool_;
  Runtime& rt;
  Slice current_{};
  int64_t cursor_ = 0;
  size_t offset_ = 0;
  bool closed_ = false;
  bool ended_ = true;
  bool advance() {
    current_ = {};
    offset_ = 0;
    wire::Bytes b(frame);
    size_t read = 0;
    while (read < frame) {
      auto r = source_->Read(frame - read, b.data() + read);
      if (!r.ok())
        throw std::runtime_error(r.status().ToString());
      if (*r == 0 && !read) {
        check(ended_, "missing final descriptor");
        return false;
      }
      check(*r > 0, "truncated Lazarus descriptor");
      read += *r;
    }
    check(!std::memcmp(magic, b.data(), 8), "bad Lazarus marker");
    size_t pos = 8;
    auto ip = wire::get(b, pos, 4);
    auto port = wire::get(b, pos, 4);
    auto id = wire::key(wire::Bytes(b.begin() + 16, b.begin() + 48));
    pos = 48;
    auto n = wire::get(b, pos, 4);
    ended_ = (n & 0x80000000u) != 0;
    n &= 0x7fffffffu;
    auto crc = wire::get(b, pos, 4);
    check(id.shuffle == rt.job() && port > 0 && port <= 65535 && n && n <= chunk, "bad descriptor fields");
    auto data = rt.fetch({uint32_t(ip), uint16_t(port)}, id, n, alloc_);
    check(data.bytes == n && checksum(data.data(), n) == crc, "shuffle length or CRC mismatch");
    if (getenv("LAZARUS_TRACE"))
      std::cerr << "Lazarus resolved " << n << " bytes\n";
    current_ = std::move(data);
    return true;
  }

 public:
  Reader(std::shared_ptr<arrow::io::InputStream> in, Allocator alloc, arrow::MemoryPool* pool, Runtime& runtime)
      : source_(std::move(in)), alloc_(std::move(alloc)), pool_(pool), rt(runtime) {}
  arrow::Status Close() override {
    if (closed_)
      return arrow::Status::OK();
    closed_ = true;
    current_ = {};
    return source_->Close();
  }
  bool closed() const override {
    return closed_;
  }
  arrow::Result<int64_t> Tell() const override {
    return cursor_;
  }
  arrow::Result<int64_t> Read(int64_t n, void* out) override {
    if (closed_ || n < 0)
      return arrow::Status::Invalid("closed or negative read");
    try {
      int64_t total = 0;
      while (total < n) {
        if ((!current_.owner || offset_ == current_.bytes) && !advance())
          break;
        size_t take = std::min<size_t>(n - total, current_.bytes - offset_);
        std::memcpy(static_cast<uint8_t*>(out) + total, static_cast<const uint8_t*>(current_.data()) + offset_, take);
        total += take;
        offset_ += take;
        cursor_ += take;
      }
      return total;
    } catch (const std::exception& e) {
      return arrow::Status::IOError("Lazarus fetch: ", e.what());
    }
  }
  arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t n) override {
    if (n < 0)
      return arrow::Status::Invalid("negative length");
    ARROW_ASSIGN_OR_RAISE(auto b, arrow::AllocateResizableBuffer(n, pool_));
    ARROW_ASSIGN_OR_RAISE(auto got, Read(n, b->mutable_data()));
    ARROW_RETURN_NOT_OK(b->Resize(got, false));
    return std::shared_ptr<arrow::Buffer>(std::move(b));
  }
};
} // namespace
RdmaPartitionWriter::RdmaPartitionWriter(Runtime& runtime, std::string name) : rt(runtime), path(std::move(name)) {
  mapped = getenv("LAZARUS_MMAP") && std::string(getenv("LAZARUS_MMAP")) == "1";
}
arrow::Status RdmaPartitionWriter::spill() {
  ARROW_ASSIGN_OR_RAISE(file, arrow::io::FileOutputStream::Open(path));
  int64_t left = total;
  for (auto& slot : blocks) {
    auto n = std::min<int64_t>(left, chunk);
    ARROW_RETURN_NOT_OK(file->Write(slot->data(), n));
    left -= n;
  }
  blocks.clear();
  return arrow::Status::OK();
}
arrow::Status RdmaPartitionWriter::Write(const void* ptr, int64_t n) {
  if (closed_ || n < 0 || n > INT64_MAX - total || (!ptr && n))
    return arrow::Status::Invalid("invalid shuffle write");
  auto src = static_cast<const uint8_t*>(ptr);
  while (n) {
    size_t off = total % chunk;
    if (!file && !off) {
      auto slot = mapped ? nullptr : rt.acquire();
      if (!slot) {
        ARROW_RETURN_NOT_OK(spill());
      } else
        blocks.push_back(std::move(slot));
    }
    if (file) {
      ARROW_RETURN_NOT_OK(file->Write(src, n));
      total += n;
      break;
    }
    auto len = std::min<size_t>(chunk - off, n);
    memcpy(static_cast<uint8_t*>(blocks.back()->data()) + off, src, len);
    total += len;
    src += len;
    n -= len;
  }
  return arrow::Status::OK();
}
arrow::Status RdmaPartitionWriter::Close() {
  if (closed_)
    return arrow::Status::OK();
  if (file) {
    ARROW_RETURN_NOT_OK(file->Close());
  }
  closed_ = true;
  return arrow::Status::OK();
}
arrow::Status RdmaPartitionWriter::commit(std::vector<int64_t>& lengths) {
  if (committed)
    return arrow::Status::Invalid("duplicate commit");
  ARROW_RETURN_NOT_OK(Close());
  committed = true;
  int64_t sum = 0;
  for (auto n : lengths) {
    if (n < 0 || n > total - sum)
      return arrow::Status::Invalid("invalid partition size");
    sum += n;
  }
  if (sum != total)
    return arrow::Status::Invalid("partition sum mismatch");
  if (file && !mapped)
    return arrow::Status::OK();
  if (!total) {
    ARROW_ASSIGN_OR_RAISE(auto empty, arrow::io::FileOutputStream::Open(path));
    return empty->Close();
  }
  uint64_t nonce = 0;
  if (getrandom(&nonce, sizeof nonce, 0) != sizeof nonce)
    return arrow::Status::IOError("getrandom");
  auto tmp = path + ".lz5." + std::to_string(nonce);
  bool published = false;
  try {
    if (mapped)
      blocks.push_back(rt.mapFile(path, total));
    std::ofstream out;
    out.exceptions(std::ios::badbit | std::ios::failbit);
    out.open(tmp, std::ios::binary | std::ios::trunc);
    std::vector<int64_t> sizes(lengths.size());
    size_t cursor = 0;
    for (size_t pid = 0; pid < lengths.size(); ++pid) {
      for (int64_t left = lengths[pid]; left > 0;) {
        size_t slot = mapped ? 0 : cursor / chunk, off = mapped ? cursor : cursor % chunk;
        size_t n = std::min<size_t>(chunk - cursor % chunk, left);
        auto ptr = static_cast<const uint8_t*>(blocks.at(slot)->data()) + off;
        auto b = pack(rt.local(), {rt.job(), nonce, slot, off}, n, checksum(ptr, n), n == size_t(left));
        out.write(reinterpret_cast<const char*>(b.data()), b.size());
        sizes[pid] += frame;
        cursor += n;
        left -= n;
      }
    }
    out.close();
    rt.publish(nonce, std::move(blocks), tmp);
    published = true;
    check(!rename(tmp.c_str(), path.c_str()), "descriptor rename failed");
    lengths.swap(sizes);
  } catch (const std::exception& e) {
    if (published)
      rt.retire(nonce);
    std::remove(tmp.c_str());
    if (mapped) {
      std::cerr << "Lazarus retained file: " << e.what() << '\n';
      return arrow::Status::OK();
    }
    return arrow::Status::IOError("Lazarus publication: ", e.what());
  }
  if (getenv("LAZARUS_TRACE"))
    std::cerr << "Lazarus published " << total << " bytes\n";
  return arrow::Status::OK();
}
std::shared_ptr<arrow::io::InputStream>
resolve(std::shared_ptr<arrow::io::InputStream> input, Allocator alloc, arrow::MemoryPool* pool, Runtime* reader) {
  if (!input || !std::getenv("LAZARUS_JOB"))
    return input;
  auto made = arrow::io::BufferedInputStream::Create(8192, pool, std::move(input));
  if (!made.ok())
    throw std::runtime_error(made.status().ToString());
  auto buffered = *made;
  auto prefix = buffered->Peek(8);
  if (!prefix.ok())
    throw std::runtime_error(prefix.status().ToString());
  if (prefix->size() != 8 || std::memcmp(prefix->data(), magic, 8))
    return buffered;
  return std::make_shared<Reader>(buffered, std::move(alloc), pool, reader ? *reader : runtime());
}
} // namespace lazarus::exchange
