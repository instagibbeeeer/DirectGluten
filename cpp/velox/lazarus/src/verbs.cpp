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

#include "lazarus/verbs.hpp"
#include <algorithm>
#include <cerrno>
#include <cstring>
#include <iterator>
#include <limits>
#include <random>
#include <system_error>
#include <thread>
namespace lazarus {
namespace {
void require(bool ok, const char* msg) {
  if (!ok)
    throw std::runtime_error(msg);
}
void check(int rc, const char* operation) {
  if (rc)
    throw std::system_error(rc > 0 ? rc : (errno ? errno : EIO), std::generic_category(), operation);
}
// A failed destruction leaves DMA ownership uncertain; do not free the backing buffer.
void destroyed(int rc) noexcept {
  if (rc)
    std::terminate();
}
} // namespace
VerbsDevice::VerbsDevice(const std::string& name, uint8_t pn, int gi) : port(pn), gidIndex(gi) {
  int count = 0;
  ibv_device** list = ibv_get_device_list(&count);
  require(list != nullptr, "ibv_get_device_list failed");
  for (int i = 0; i < count; ++i) {
    if (name.empty() || name == ibv_get_device_name(list[i])) {
      context = ibv_open_device(list[i]);
      if (context)
        break;
    }
  }
  ibv_free_device_list(list);
  require(context != nullptr, "RDMA device not available");
  try {
    check(ibv_query_port(context, port, &portAttr), "ibv_query_port");
    require(portAttr.state == IBV_PORT_ACTIVE, "RDMA port not active");
    if (gidIndex >= 0) {
      require(gidIndex < portAttr.gid_tbl_len && gidIndex <= 255, "GID index out of range");
      check(ibv_query_gid(context, port, gidIndex, &gid), "ibv_query_gid");
      bool nonzero = false;
      for (auto b : gid.raw)
        nonzero |= (b != 0);
      require(nonzero, "selected GID is zero");
    } else {
      require(
          portAttr.link_layer == IBV_LINK_LAYER_INFINIBAND && portAttr.lid,
          "RoCE requires an explicit matching GID index");
    }
    pd = ibv_alloc_pd(context);
    require(pd != nullptr, "ibv_alloc_pd failed");
  } catch (...) {
    destroyed(ibv_close_device(context));
    context = nullptr;
    throw;
  }
}
VerbsDevice::~VerbsDevice() {
  if (pd)
    destroyed(ibv_dealloc_pd(pd));
  if (context)
    destroyed(ibv_close_device(context));
}
std::shared_ptr<Region> VerbsMemory::allocate(size_t bytes, bool exportRead) {
  auto token = budget_->reserve(bytes);
  auto allocation = allocator_(bytes);
  require(allocation.owner && allocation.data && allocation.size == bytes, "allocator returned invalid allocation");
  // Receiver needs LOCAL_WRITE for NIC DMA. Published blocks are remote-read-only.
  int access = exportRead ? IBV_ACCESS_REMOTE_READ : IBV_ACCESS_LOCAL_WRITE;
  ibv_mr* mr = ibv_reg_mr(device_->pd, allocation.data, bytes, access);
  if (!mr)
    throw std::system_error(errno ? errno : ENOMEM, std::generic_category(), "ibv_reg_mr (check memlock)");
  // Retain PD/context until MR destruction.
  auto registration =
      std::shared_ptr<void>(mr, [device = device_](void* p) { destroyed(ibv_dereg_mr(static_cast<ibv_mr*>(p))); });
  return std::make_shared<Region>(
      std::move(allocation), std::move(token), std::move(registration), mr->lkey, mr->rkey, exportRead);
}
RcConnection::RcConnection(std::shared_ptr<VerbsDevice> d) : device_(std::move(d)) {
  psn_ = std::random_device{}() & 0xffffff;
  try {
    cq_ = ibv_create_cq(device_->context, 16, nullptr, nullptr, 0);
    require(cq_ != nullptr, "ibv_create_cq failed");
    ibv_qp_init_attr a{};
    a.send_cq = cq_;
    a.recv_cq = cq_;
    a.qp_type = IBV_QPT_RC;
    a.cap.max_send_wr = 8;
    a.cap.max_recv_wr = 1;
    a.cap.max_send_sge = 1;
    a.cap.max_recv_sge = 1;
    qp_ = ibv_create_qp(device_->pd, &a);
    require(qp_ != nullptr, "ibv_create_qp failed");
    ibv_qp_attr init{};
    init.qp_state = IBV_QPS_INIT;
    init.pkey_index = 0;
    init.port_num = device_->port;
    init.qp_access_flags = IBV_ACCESS_REMOTE_READ;
    check(ibv_modify_qp(qp_, &init, IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS), "QP INIT");
  } catch (...) {
    close();
    throw;
  }
}
void RcConnection::close() noexcept {
  connected_ = false;
  if (qp_) {
    destroyed(ibv_destroy_qp(qp_));
    qp_ = nullptr;
  }
  if (cq_) {
    destroyed(ibv_destroy_cq(cq_));
    cq_ = nullptr;
  }
}
RcConnection::~RcConnection() {
  close();
}
wire::Endpoint RcConnection::endpoint() const {
  require(qp_ != nullptr, "QP closed");
  wire::Endpoint e{};
  e.qpn = qp_->qp_num;
  e.psn = psn_;
  e.lid = device_->portAttr.lid;
  e.mtu = device_->portAttr.active_mtu;
  e.global = device_->gidIndex >= 0;
  std::copy(std::begin(device_->gid.raw), std::end(device_->gid.raw), e.gid.begin());
  return e;
}
void RcConnection::connect(const wire::Endpoint& peer) {
  require(qp_ && !connected_, "invalid QP state");
  require(peer.global == static_cast<uint32_t>(device_->gidIndex >= 0), "GID routing mismatch");
  ibv_qp_attr a{};
  a.qp_state = IBV_QPS_RTR;
  a.path_mtu = static_cast<ibv_mtu>(std::min(peer.mtu, static_cast<uint32_t>(device_->portAttr.active_mtu)));
  a.dest_qp_num = peer.qpn;
  a.rq_psn = peer.psn;
  a.max_dest_rd_atomic = 1;
  a.min_rnr_timer = 12;
  a.ah_attr.dlid = static_cast<uint16_t>(peer.lid);
  a.ah_attr.sl = 0;
  a.ah_attr.src_path_bits = 0;
  a.ah_attr.port_num = device_->port;
  if (peer.global) {
    a.ah_attr.is_global = 1;
    std::copy(peer.gid.begin(), peer.gid.end(), std::begin(a.ah_attr.grh.dgid.raw));
    a.ah_attr.grh.sgid_index = static_cast<uint8_t>(device_->gidIndex);
    a.ah_attr.grh.hop_limit = 64;
  }
  check(
      ibv_modify_qp(
          qp_,
          &a,
          IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC |
              IBV_QP_MIN_RNR_TIMER),
      "QP RTR");
  a = {};
  a.qp_state = IBV_QPS_RTS;
  a.timeout = 14;
  a.retry_cnt = 7;
  a.rnr_retry = 7;
  a.sq_psn = psn_;
  a.max_rd_atomic = 1;
  check(
      ibv_modify_qp(
          qp_,
          &a,
          IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN |
              IBV_QP_MAX_QP_RD_ATOMIC),
      "QP RTS");
  connected_ = true;
}
void RcConnection::read(RemoteRegion r, Region& local, std::chrono::milliseconds timeout) {
  require(
      connected_ && r.bytes > 0 && r.bytes <= local.size() && r.address &&
          r.bytes - 1 <= std::numeric_limits<uint64_t>::max() - r.address,
      "invalid RDMA read");
  constexpr size_t chunk = 1 << 20;
  try {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    for (uint64_t offset = 0; offset < r.bytes;) {
      require(std::chrono::steady_clock::now() < deadline, "RDMA read timeout");
      auto n = static_cast<uint32_t>(std::min<uint64_t>(chunk, r.bytes - offset));
      ibv_sge sge{};
      sge.addr = reinterpret_cast<uintptr_t>(local.data()) + offset;
      sge.length = n;
      sge.lkey = local.lkey();
      ibv_send_wr wr{}, *bad = nullptr;
      wr.wr_id = offset + 1;
      wr.sg_list = &sge;
      wr.num_sge = 1;
      wr.opcode = IBV_WR_RDMA_READ;
      wr.send_flags = IBV_SEND_SIGNALED;
      wr.wr.rdma.remote_addr = r.address + offset;
      wr.wr.rdma.rkey = r.rkey;
      check(ibv_post_send(qp_, &wr, &bad), "ibv_post_send");
      for (;;) {
        ibv_wc wc{};
        int count = ibv_poll_cq(cq_, 1, &wc);
        require(count >= 0, "CQ poll failed");
        if (count) {
          if (wc.status != IBV_WC_SUCCESS)
            throw std::runtime_error(std::string("RDMA read failed: ") + ibv_wc_status_str(wc.status));
          require(wc.opcode == IBV_WC_RDMA_READ && wc.wr_id == wr.wr_id, "unexpected completion");
          break;
        }
        require(std::chrono::steady_clock::now() < deadline, "RDMA completion timeout");
        std::this_thread::yield();
      }
      offset += n;
    }
  } catch (...) {
    // Cancel/flush outstanding DMA by destroying the QP before caller reclaims local memory.
    close();
    throw;
  }
}
} // namespace lazarus
