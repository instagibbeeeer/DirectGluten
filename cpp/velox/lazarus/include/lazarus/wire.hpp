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
#include <array>
#include <limits>
#include <vector>
#include "lazarus/core.hpp"
namespace lazarus::wire {
using Bytes = std::vector<uint8_t>;
inline void put(Bytes& out, uint64_t v, size_t n) {
  for (size_t i = n; i > 0; --i)
    out.push_back(static_cast<uint8_t>(v >> ((i - 1) * 8)));
}
inline uint64_t get(const Bytes& in, size_t& pos, size_t n) {
  if (pos > in.size() || n > in.size() - pos)
    throw std::runtime_error("truncated wire frame");
  uint64_t v = 0;
  for (size_t i = 0; i < n; ++i)
    v = (v << 8) | in[pos++];
  return v;
}
inline Bytes key(BlockId b) {
  Bytes out;
  for (auto v : {b.shuffle, b.map, b.attempt, b.partition})
    put(out, v, 8);
  return out;
}
inline BlockId key(const Bytes& in) {
  if (in.size() != 32)
    throw std::runtime_error("bad block key");
  size_t p = 0;
  return {get(in, p, 8), get(in, p, 8), get(in, p, 8), get(in, p, 8)};
}
enum class Status : uint32_t { ok = 0, missing = 1 };
inline Bytes descriptor(Status status, RemoteRegion r = {}) {
  Bytes b;
  put(b, static_cast<uint32_t>(status), 4);
  put(b, r.address, 8);
  put(b, r.rkey, 4);
  put(b, r.bytes, 8);
  return b;
}
inline RemoteRegion descriptor(const Bytes& b, size_t maxBytes) {
  if (b.size() != 24)
    throw std::runtime_error("bad descriptor");
  size_t p = 0;
  auto status = get(b, p, 4);
  if (status == 1)
    throw std::out_of_range("remote block not found");
  if (status != 0)
    throw std::runtime_error("bad remote status");
  RemoteRegion r{get(b, p, 8), static_cast<uint32_t>(get(b, p, 4)), get(b, p, 8)};
  if (!r.address || !r.bytes || r.bytes > maxBytes || r.bytes - 1 > std::numeric_limits<uint64_t>::max() - r.address)
    throw std::runtime_error("invalid remote region");
  return r;
}
struct Endpoint {
  uint32_t qpn{}, psn{}, lid{}, mtu{}, global{};
  std::array<uint8_t, 16> gid{};
};
inline Bytes endpoint(const Endpoint& e) {
  Bytes b;
  put(b, 0x4c5a5253, 4);
  put(b, 1, 4);
  for (auto v : {e.qpn, e.psn, e.lid, e.mtu, e.global})
    put(b, v, 4);
  b.insert(b.end(), e.gid.begin(), e.gid.end());
  return b;
}
inline Endpoint endpoint(const Bytes& b) {
  if (b.size() != 44)
    throw std::runtime_error("bad endpoint");
  size_t p = 0;
  if (get(b, p, 4) != 0x4c5a5253 || get(b, p, 4) != 1)
    throw std::runtime_error("protocol mismatch");
  Endpoint e;
  e.qpn = get(b, p, 4);
  e.psn = get(b, p, 4);
  e.lid = get(b, p, 4);
  e.mtu = get(b, p, 4);
  e.global = get(b, p, 4);
  for (auto& c : e.gid)
    c = static_cast<uint8_t>(get(b, p, 1));
  if (!e.qpn || e.qpn > 0xffffff || e.psn > 0xffffff || e.lid > 0xffff || e.mtu < 1 || e.mtu > 5 || e.global > 1)
    throw std::runtime_error("invalid endpoint");
  return e;
}
} // namespace lazarus::wire
