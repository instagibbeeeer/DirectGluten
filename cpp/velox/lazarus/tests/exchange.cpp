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
#include <arrow/buffer.h>
#include <arrow/io/memory.h>
#include <unistd.h>
#include <cassert>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
using namespace lazarus;
using namespace lazarus::exchange;
namespace fs = std::filesystem;
std::string bytes(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  assert(in);
  return {std::istreambuf_iterator<char>(in), {}};
}
auto reader(Runtime& r, const std::string& s) {
  auto in = std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(s));
  return resolve(in, alignedAllocator(), arrow::default_memory_pool(), &r);
}
void verify(Runtime& r, const std::string& desc, const std::string& expected) {
  auto in = reader(r, desc);
  std::string data(expected.size(), 0);
  auto n = in->Read(data.size(), data.data());
  assert(n.ok() && *n == int64_t(data.size()) && data == expected);
  assert(in->Read(1).ValueOrDie()->size() == 0);
  assert(in->Close().ok());
}
int main(int argc, char** argv) try {
  if (argc == 3) {
    Runtime node(alignedAllocator());
    std::string file = argv[2], sample(2 * chunk + 123, 'q');
    sample[chunk] = '!';
    sample.back() = '?';
    if (std::string(argv[1]) == "map") {
      {
        RdmaPartitionWriter output(node, file);
        std::vector<int64_t> sizes{int64_t(sample.size())};
        assert(output.Write(sample.data(), sample.size()).ok());
        assert(output.commit(sizes).ok() && sizes[0] == 168);
      }
      for (int i = 0; i < 600 && fs::exists(file); i++)
        usleep(50000);
      assert(!fs::exists(file));
    } else {
      auto desc = bytes(file);
      verify(node, desc, sample);
      verify(node, desc, sample);
      std::cout << "PASS separate reducer process and repeated read\n";
    }
    return 0;
  }
  char dir[] = "/tmp/lztest-XXXXXX";
  assert(mkdtemp(dir));
  std::string path = std::string(dir) + "/map";
  unsetenv("LAZARUS_MMAP");
  Runtime tx(alignedAllocator()), rx(alignedAllocator());
  std::string data(2 * chunk + 11, 0);
  for (size_t i = 0; i < data.size(); ++i)
    data[i] = char(i % 251);
  auto write = [&](std::string name) {
    RdmaPartitionWriter w(tx, name);
    std::vector<int64_t> sizes{1, 0, int64_t(chunk) + 5, int64_t(chunk) + 5};
    assert(w.Write(data.data(), 72).ok());
    assert(w.Write(data.data() + 72, data.size() - 72).ok());
    assert(w.Tell().ValueOrDie() == int64_t(data.size()));
    assert(w.Close().ok());
    auto status = w.commit(sizes);
    if (!status.ok())
      std::cerr << status.ToString() << std::endl;
    assert(status.ok() && !w.commit(sizes).ok());
    return sizes;
  };
  auto sizes = write(path);
  assert((sizes == std::vector<int64_t>{56, 0, 112, 112}));
  fs::rename(path, path + "-committed");
  auto d = bytes(path + "-committed");
  assert(tx.sweep() == 1 && d.size() == 280);
  verify(rx, d.substr(56, 112), data.substr(1, chunk + 5));
  verify(rx, d.substr(168), data.substr(chunk + 6));
  verify(tx, d, data);
  std::vector<std::future<void>> readers;
  for (int i = 0; i < 5; ++i)
    readers.emplace_back(std::async(std::launch::async, [&] { verify(rx, d, data); }));
  for (auto& f : readers)
    f.get();
  auto bad = d;
  bad[55] ^= 1;
  assert(!reader(rx, bad)->Read(10).ok());
  assert(!reader(rx, d.substr(0, 42))->Read(10).ok());
  assert(!reader(rx, d.substr(56, 56))->Read(chunk + 1).ok());
  write(path);
  assert(bytes(path) == data);
  verify(rx, bytes(path), data);
  auto held = reader(tx, d.substr(56, 112));
  assert(held->Read(1).ok());
  fs::remove(path + "-committed");
  assert(tx.sweep() == 0);
  assert(!reader(rx, d)->Read(1).ok());
  auto a = tx.acquire(), b = tx.acquire();
  assert(a && b && !tx.acquire());
  assert(held->Read(chunk - 2).ValueOrDie()->ToString() == data.substr(2, chunk - 2));
  held.reset();
  assert(tx.acquire());
  a.reset();
  b.reset();
  std::string big(3 * chunk + 99, 'x');
  {
    RdmaPartitionWriter w(tx, path);
    assert(w.Write(big.data(), big.size()).ok());
    std::vector<int64_t> lengths{int64_t(big.size())};
    assert(w.commit(lengths).ok());
    assert(bytes(path) == big && tx.sweep() == 0);
  }
  {
    RdmaPartitionWriter empty(tx, path);
    std::vector<int64_t> lengths{0, 0};
    assert(empty.commit(lengths).ok() && bytes(path).empty());
  }
  {
    RdmaPartitionWriter invalid(tx, path);
    std::vector<int64_t> lengths{12};
    assert(!invalid.commit(lengths).ok());
  }
  setenv("LAZARUS_MMAP", "1", 1);
  write(path);
  verify(rx, bytes(path), data);
  assert(tx.sweep() == 1);
  fs::remove_all(dir);
  assert(tx.sweep() == 0);
  std::cout
      << "PASS partition boundaries, retry, concurrent reads, local leases, cleanup, CRC, truncation, spill, mmap\n";
} catch (const std::exception& e) {
  std::cerr << "test failed: " << e.what() << std::endl;
  return 1;
}
