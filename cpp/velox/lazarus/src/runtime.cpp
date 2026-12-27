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

#include "lazarus/runtime.hpp"
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <future>
#include <iostream>
#include <limits>
#include <system_error>
#include <thread>
#include "lazarus/wire.hpp"
#ifdef WITH_RDMA
#include "lazarus/verbs.hpp"
#endif
using namespace lazarus;
namespace {
void require(bool ok, const char* msg) {
  if (!ok)
    throw std::runtime_error(msg);
}
class Socket {
  int fd_ = -1;

 public:
  explicit Socket(int fd) : fd_(fd) {
    require(fd >= 0, "socket failed");
  }
  ~Socket() {
    if (fd_ >= 0)
      ::close(fd_);
  }
  Socket(const Socket&) = delete;
  Socket& operator=(const Socket&) = delete;
  Socket(Socket&& s) noexcept : fd_(s.fd_) {
    s.fd_ = -1;
  }
  int fd() const {
    return fd_;
  }
  void timeouts() {
    int one = 1;
    setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    timeval t{12, 0};
    require(setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &t, sizeof(t)) == 0, "receive timeout setup failed");
    require(setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &t, sizeof(t)) == 0, "send timeout setup failed");
  }
  void send(const wire::Bytes& data) const {
    sendRaw(data.data(), data.size());
  }
  void sendRaw(const uint8_t* src, size_t size) const {
    size_t off = 0;
    while (off < size) {
      auto n = ::send(fd_, src + off, size - off, MSG_NOSIGNAL);
      if (n < 0 && errno == EINTR)
        continue;
      require(n > 0, "TCP send failed");
      off += n;
    }
  }
  void receive(void* target, size_t size) const {
    auto* b = static_cast<uint8_t*>(target);
    size_t off = 0;
    while (off < size) {
      auto n = ::recv(fd_, b + off, size - off, 0);
      if (n < 0 && errno == EINTR)
        continue;
      require(n > 0, "TCP receive failed or disconnected");
      off += n;
    }
  }
  wire::Bytes recv(size_t size) const {
    wire::Bytes b(size);
    receive(b.data(), size);
    return b;
  }
};
Socket dial(const char* host, const char* port, bool listenMode) {
  addrinfo hint{};
  hint.ai_family = AF_UNSPEC;
  hint.ai_socktype = SOCK_STREAM;
  if (listenMode)
    hint.ai_flags = AI_PASSIVE;
  addrinfo* raw = nullptr;
  int rc = getaddrinfo(host, port, &hint, &raw);
  if (rc)
    throw std::runtime_error(gai_strerror(rc));
  std::unique_ptr<addrinfo, decltype(&freeaddrinfo)> list(raw, freeaddrinfo);
  for (auto p = raw; p; p = p->ai_next) {
    int fd = socket(p->ai_family, p->ai_socktype | SOCK_CLOEXEC, p->ai_protocol);
    if (fd < 0)
      continue;
    Socket s(fd);
    s.timeouts();
    if (listenMode) {
      int yes = 1;
      setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
      if (bind(fd, p->ai_addr, p->ai_addrlen) == 0 && listen(fd, 8) == 0)
        return s;
    } else if (::connect(fd, p->ai_addr, p->ai_addrlen) == 0)
      return s;
  }
  throw std::runtime_error(listenMode ? "listen failed" : "connect failed");
}
#ifdef WITH_RDMA
void ready(Socket& s, RcConnection& qp, bool server) {
  wire::Endpoint peer{};
  if (server) {
    peer = wire::endpoint(s.recv(44));
    s.send(wire::endpoint(qp.endpoint()));
  } else {
    s.send(wire::endpoint(qp.endpoint()));
    peer = wire::endpoint(s.recv(44));
  }
  qp.connect(peer);
  // Both sides must be RTS before exposing/reading memory.
  s.send({1});
  require(s.recv(1) == wire::Bytes{1}, "QP not ready");
}

#endif
int option(const char* key, int value, int low, int high) {
  auto s = getenv(key);
  if (s)
    value = std::stoi(s);
  require(value >= low && value <= high, key);
  return value;
}
// A lease returns its slab only after all published and in-flight references
// disappear.
struct Pool : std::enable_shared_from_this<Pool> {
  std::mutex lock;
  Slabs free;
  void init(Memory& mem, int count, bool publish) {
    free.reserve(count);
    for (int i = 0; i < count; ++i)
      free.push_back(mem.allocate(chunk, publish));
  }
  std::shared_ptr<Region> take() {
    std::shared_ptr<Region> slot;
    {
      std::lock_guard guard(lock);
      if (free.empty())
        return {};
      slot = std::move(free.back());
      free.pop_back();
    }
    auto raw = slot.get();
    return {raw, [self = shared_from_this(), slot = std::move(slot)](Region*) mutable {
              std::lock_guard guard(self->lock);
              self->free.push_back(std::move(slot));
            }};
  }
};
struct Entry {
  Slabs slabs;
  std::shared_ptr<int> inode;
};
struct RdmaRegistry {
  std::mutex lock;
  std::unordered_map<uint64_t, Entry> maps;
  Slice lease(BlockId id, size_t n) {
    std::lock_guard guard(lock);
    auto slot = maps.at(id.map).slabs.at(id.attempt);
    require(id.partition <= slot->size() && n <= slot->size() - id.partition, "out of range");
    return {std::move(slot), id.partition, n};
  }
};
struct Connection {
  Socket socket;
#ifdef WITH_RDMA
  RcConnection qp;
  Connection(Socket s, std::shared_ptr<VerbsDevice> device) : socket(std::move(s)), qp(device) {
    ready(socket, qp, false);
  }
#else
  explicit Connection(Socket s) : socket(std::move(s)) {}
#endif
};
struct RdmaConnectionManager {
  std::mutex lock;
  std::unique_ptr<Connection> session;
};
} // namespace
namespace lazarus {
bool enabled() {
  return getenv("LAZARUS_JOB") != nullptr;
}
// Backend init/teardown run outside the lifetime of all task readers and writers.
static std::unique_ptr<Runtime>& instance() {
  static std::unique_ptr<Runtime> owner;
  return owner;
}
Runtime& runtime(Allocator alloc) {
  auto& owner = instance();
  if (!owner && alloc)
    owner = std::make_unique<Runtime>(std::move(alloc));
  require(bool(owner), "backend not initialized");
  return *owner;
}
void shutdownRuntime() {
  instance().reset();
}
struct Runtime::Impl {
  uint64_t job;
  Peer local{};
  std::shared_ptr<Pool> send = std::make_shared<Pool>(), receive = std::make_shared<Pool>();
  std::shared_ptr<Budget> mapped = std::make_shared<Budget>(size_t(option("LAZARUS_MMAP_MB", 128, 1, 65536)) * chunk);
#ifdef WITH_RDMA
  std::shared_ptr<VerbsDevice> device;
#endif
  std::shared_ptr<Budget> overflow = std::make_shared<Budget>(8 * chunk);
  RdmaRegistry registry;
  std::mutex peersLock;
  std::unordered_map<uint64_t, std::shared_ptr<RdmaConnectionManager>> peers;
  std::unique_ptr<Socket> listener;
  std::atomic<bool> stop{false};
  std::thread acceptor;
  std::vector<std::future<void>> tasks;
  explicit Impl(Allocator alloc) {
    require(enabled() && bool(alloc), "Lazarus backend not initialized");
    job = std::stoull(getenv("LAZARUS_JOB"));
    require(job, "zero job");
    const char* ip = getenv("LAZARUS_IP");
    if (!ip)
      ip = getenv("SPARK_LOCAL_IP");
    in_addr addr{};
    require(ip && inet_pton(AF_INET, ip, &addr) == 1 && addr.s_addr, "set LAZARUS_IP per host");
    local.ipv4 = ntohl(addr.s_addr);
    int tx = option("LAZARUS_TX_MB", 64, 1, 65536), rx = option("LAZARUS_RX_MB", 8, 1, 4096);
    auto budget = std::make_shared<Budget>((size_t(tx) + rx) * chunk);
#ifdef WITH_RDMA
    auto name = getenv("LAZARUS_DEVICE");
    device = std::make_shared<VerbsDevice>(
        name ? name : "", option("LAZARUS_RDMA_PORT", 1, 1, 255), option("LAZARUS_GID_INDEX", -1, -1, 255));
    VerbsMemory mem(device, budget, alloc);
#else
    require(local.ipv4 == INADDR_LOOPBACK, "test build is loopback-only");
    LocalMemory mem(budget, alloc);
#endif
    send->init(mem, tx, true);
    receive->init(mem, rx, false);
    listener = std::make_unique<Socket>(dial(ip, std::to_string(option("LAZARUS_PORT", 0, 0, 65535)).c_str(), true));
    sockaddr_in here{};
    socklen_t len = sizeof here;
    require(!getsockname(listener->fd(), reinterpret_cast<sockaddr*>(&here), &len), "getsockname");
    local.port = ntohs(here.sin_port);
  }
  void serve(Socket s) {
    s.timeouts();
#ifdef WITH_RDMA
    // On disconnect tear down QP before releasing any outstanding read lease.
    Slice lease{};
    RcConnection qp(device);
    ready(s, qp, true);
#else
    Slice lease{};
#endif
    while (!stop) {
      pollfd fd{s.fd(), POLLIN, 0};
      int n = poll(&fd, 1, 200);
      if (n < 0)
        return;
      if (!n)
        continue;
      auto id = wire::key(s.recv(32));
      auto b = s.recv(4);
      size_t pos = 0;
      auto bytes = wire::get(b, pos, 4);
      require(id.shuffle == job && bytes && bytes <= chunk, "bad request");
      lease = registry.lease(id, bytes);
      auto remote = lease.owner->remote();
      remote.address += lease.offset;
      remote.bytes = bytes;
      s.send(wire::descriptor(wire::Status::ok, remote));
#ifndef WITH_RDMA
      s.sendRaw(lease.data(), bytes);
#endif
      require(s.recv(1)[0] == 1, "missing ACK");
      lease = {};
    }
  }
  void run(Runtime* self) {
    while (!stop) {
      pollfd f{listener->fd(), POLLIN, 0};
      int n = poll(&f, 1, 200);
      try {
        self->sweep();
        tasks.erase(
            std::remove_if(
                tasks.begin(),
                tasks.end(),
                [](auto& t) { return t.wait_for(std::chrono::seconds(0)) == std::future_status::ready; }),
            tasks.end());
        if (n <= 0 || !(f.revents & POLLIN))
          continue;
        Socket socket(accept4(listener->fd(), nullptr, nullptr, SOCK_CLOEXEC));
        if (tasks.size() < 128)
          tasks.push_back(
              std::async(std::launch::async, [this, s = std::move(socket)]() mutable { serve(std::move(s)); }));
      } catch (const std::exception& e) {
        std::cerr << "Lazarus listener: " << e.what() << '\n';
      }
    }
  }
};
Runtime::Runtime(Allocator alloc) : p(std::make_unique<Impl>(std::move(alloc))) {
  p->acceptor = std::thread([this] { p->run(this); });
}
Runtime::~Runtime() {
  p->stop = true;
  p->acceptor.join();
  p->peers.clear();
  p->tasks.clear();
}
Peer Runtime::local() const {
  return p->local;
}
uint64_t Runtime::job() const {
  return p->job;
}
std::shared_ptr<Region> Runtime::acquire() {
  return p->send->take();
}
std::shared_ptr<Region> Runtime::mapFile(const std::string& path, size_t n) {
  Allocator mapping = [&](size_t size) -> Allocation {
    int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
    require(fd >= 0, "cannot open shuffle mapping");
    void* ptr = mmap(nullptr, size, PROT_READ, MAP_PRIVATE, fd, 0);
    close(fd);
    require(ptr != MAP_FAILED, "mmap failed");
    return {std::shared_ptr<void>(ptr, [size](void* data) { munmap(data, size); }), ptr, size};
  };
#ifdef WITH_RDMA
  VerbsMemory mem(p->device, p->mapped, mapping);
#else
  LocalMemory mem(p->mapped, mapping);
#endif
  return mem.allocate(n, true);
}
void Runtime::publish(uint64_t nonce, Slabs slabs, const std::string& path) {
  auto fd = std::shared_ptr<int>(new int(open(path.c_str(), O_PATH | O_CLOEXEC)), [](int* f) {
    if (*f >= 0)
      close(*f);
    delete f;
  });
  require(*fd >= 0, "cannot watch descriptor inode");
  auto& r = p->registry;
  std::lock_guard guard(r.lock);
  require(r.maps.emplace(nonce, Entry{std::move(slabs), fd}).second, "duplicate nonce");
}
void Runtime::retire(uint64_t nonce) {
  auto& r = p->registry;
  std::lock_guard guard(r.lock);
  r.maps.erase(nonce);
}
size_t Runtime::sweep() {
  auto& r = p->registry;
  std::lock_guard guard(r.lock);
  for (auto i = r.maps.begin(); i != r.maps.end();) {
    struct stat st {};
    if (!fstat(*i->second.inode, &st) && !st.st_nlink)
      i = r.maps.erase(i);
    else
      ++i;
  }
  return r.maps.size();
}
// Key fields are job, random map-attempt nonce, slab index and byte offset.
Slice Runtime::fetch(Peer peer, BlockId id, size_t n, Allocator fallback) {
  require(id.shuffle == job() && n && n <= chunk && peer.port && peer.ipv4, "invalid request");
  if (peer.ipv4 == local().ipv4 && peer.port == local().port)
    return p->registry.lease(id, n);
#ifndef WITH_RDMA
  require(peer.ipv4 == INADDR_LOOPBACK, "invalid test peer");
#endif
  auto slot = p->receive->take();
  if (!slot) {
#ifdef WITH_RDMA
    slot = VerbsMemory(p->device, p->overflow, fallback).allocate(n);
#else
    slot = LocalMemory(p->overflow, fallback).allocate(n);
#endif
  }
  std::shared_ptr<RdmaConnectionManager> manager;
  {
    std::lock_guard guard(p->peersLock);
    auto& m = p->peers[(uint64_t(peer.ipv4) << 16) | peer.port];
    if (!m)
      m = std::make_shared<RdmaConnectionManager>();
    manager = m;
  }
  std::lock_guard guard(manager->lock);
  auto& session = manager->session;
  for (int attempt = 0;; ++attempt) {
    try {
      if (!session) {
        in_addr addr{htonl(peer.ipv4)};
        char ip[INET_ADDRSTRLEN];
        require(inet_ntop(AF_INET, &addr, ip, sizeof ip), "peer ip");
        auto s = dial(ip, std::to_string(peer.port).c_str(), false);
#ifdef WITH_RDMA
        session = std::make_unique<Connection>(std::move(s), p->device);
#else
        session = std::make_unique<Connection>(std::move(s));
#endif
      }
      auto& s = session->socket;
      auto request = wire::key(id);
      wire::put(request, n, 4);
      s.send(request);
      auto desc = wire::descriptor(s.recv(24), n);
      require(desc.bytes == n, "length mismatch");
#ifdef WITH_RDMA
      session->qp.read(desc, *slot);
#else
      s.receive(slot->data(), n);
#endif
      s.send({1});
      if (getenv("LAZARUS_TRACE"))
        std::cerr << "Lazarus remote read " << n << " bytes\n";
      return {slot, 0, n};
    } catch (...) {
      session.reset();
      if (attempt)
        throw;
    }
  }
}
} // namespace lazarus
