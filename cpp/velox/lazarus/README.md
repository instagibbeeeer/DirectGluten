# Lazarus 0.5 for Apache Gluten

Experimental Linux CPU shuffle. Use a single trusted application on an isolated network.
This version removes the separate Lazarus process. No install.py, server binary, or Java agent is needed.
All executors must have the same build and settings. Never mix v0.4 and v0.5.

## Test the transport before building Gluten

From cpp/velox/lazarus on Linux with a C++20 compiler, Python 3, zlib development files and PyArrow 25.0.1 installed, run

    bash bin/test
    bash bin/test rdma

The first command exercises TCP only on loopback. The second requires libibverbs development files, an active HCA with local loopback support and adequate locked memory. Set LAZARUS_DEVICE and LAZARUS_GID_INDEX as needed.
The tests launch separate producer and consumer processes as well as local and concurrent readers. They use aligned allocations in place of Velox and bypass Spark. For an actual two-host test use the compiled test-rdma binary on both hosts, set the same LAZARUS_JOB and each host's own LAZARUS_IP. Run the map command on A and the reduce command on B within 30 seconds. Supply a shared test directory visible at the same path on both hosts.

    # A
    build/test-rdma map /shared/unique-test.desc
    # B, after publication
    build/test-rdma reduce /shared/unique-test.desc && rm /shared/unique-test.desc

Use a fresh filename. Only descriptors cross the shared directory. Each host needs working IP connectivity and RDMA routing.

## Build and enable

Use the pinned Gluten source and the dependencies from its Velox build guide. From the Gluten root in a fresh Linux build environment, choose one build mode. The upstream build can install dependencies and consume substantial disk space.

    export GLUTEN_LAZARUS_MODE=loopback
    ./dev/buildbundle-veloxbe.sh --enable_vcpkg=ON --enable_s3=OFF --enable_gcs=OFF --enable_hdfs=OFF --enable_abfs=OFF

For RDMA, install libibverbs development headers and provider, set GLUTEN_LAZARUS_MODE=rdma instead and rebuild. Native CMake alternatives are -DENABLE_LAZARUS=ON or -DLAZARUS_LOOPBACK_TEST=ON. Both options default off. Use a clean build directory when changing modes.

For a local Spark smoke test point SPARK_HOME and GLUTEN_JAR at the matching Spark install and newly built bundle. Run bash cpp/velox/lazarus/bin/smoke. It requires correct grouped sums plus publication and resolution log lines. Local Spark uses an in-process lease and does not prove a remote transfer.

For distributed tests use fixed executors. Disable external shuffle service, dynamic allocation, push shuffle, decommission shuffle migration and AQE for initial tests. Give every executor an identical nonzero numeric LAZARUS_JOB via spark.executorEnv.LAZARUS_JOB. Set LAZARUS_IP separately on each host to a reachable IPv4 address, or use SPARK_LOCAL_IP. Never set every host to the same IP. The driver also needs valid settings if its environment enables Lazarus. Unset LAZARUS_JOB to use ordinary Gluten. Set LAZARUS_TRACE=1 for diagnostics. Look for Lazarus remote read on a reducer in the verbs build.

| Environment | Meaning |
|---|---|
| LAZARUS_PORT | TCP control port, default 0 selects a free port per process |
| LAZARUS_DEVICE, LAZARUS_RDMA_PORT | Device name and port, defaults first device and port 1 |
| LAZARUS_GID_INDEX | Explicit GID index for RoCE, default -1 for native InfiniBand |
| LAZARUS_TX_MB, LAZARUS_RX_MB | Registered 1 MiB slots, default 64 and 8. Reserve extra process overhead and memlock. RX overflow allows an additional 8 MiB of task-backed buffers. |
| LAZARUS_MMAP | Set to 1 to write a file and register its read-only private mapping at commit instead of streaming into TX slots |
| LAZARUS_MMAP_MB | Additional mapping registration budget in MiB, default 128 |

## Source walkthrough

1. VeloxBackend.cc initializes the executor runtime after the process Velox manager. A dedicated Velox leaf pool owns the reusable slabs. Backend teardown stops the listener and drains sessions before releasing memory.
2. VeloxHashShuffleWriter.cc and VeloxSortShuffleWriter.cc supply RdmaPartitionWriter to LocalPartitionWriter. Sort installs it before final eviction. The existing partition writer still serializes, compresses and merges spills. Only the final Arrow sink changes.
3. src/exchange.cpp writes the byte stream into slabs and uses the exact per-partition lengths to locate every slice. On pool pressure the whole map switches to an ordinary raw shuffle file, including bytes already buffered. Earlier Gluten temporary spills are unchanged. Optional mmap mode preserves raw output if registration fails.
4. At commit the writer publishes immutable buffers under a random map-attempt nonce, atomically installs a descriptor file and updates physical index lengths. Each 56-byte frame contains a version marker, endpoint, numeric job, nonce, slab index, offset, length with a final flag, and CRC32. Empty partitions have zero bytes.
5. Spark fetches descriptor blocks in the usual way. VeloxShuffleReader.cc resolves them before hash decoding or sort decompression. Raw streams pass through. src/runtime.cpp handles local leases and peer sessions. In RDMA mode TCP carries setup, requests, remote metadata and acknowledgements. src/verbs.cpp uses one-sided RDMA READ with a completion deadline. A stale connection gets one retry.
6. Runtime::sweep tracks each published descriptor inode with an O_PATH handle. A local same-filesystem rename keeps it live. Unlink on abort, replacement or Spark cleanup retires the entry. Outstanding leases hold slabs until completion or QP teardown. Reusable registrations end at executor shutdown. Per-map mappings end after the last lease.

## Limits

This design assumes trusted peers. The control channel lacks authentication and encryption. An rkey covers the entire registered slab and is reused. Do not expose it to untrusted clients or tenants. Use a separate isolated test fabric.
Only local CPU hash and sort paths are instrumented. RSS and GPU remain unchanged. No promise of zero-copy end to end. Descriptors still use files. Buffer copies, checksumming and synchronized reads per peer cost CPU. The listener caps incoming sessions at 128. Each live map holds one descriptor file handle. Budget and size file descriptor limits accordingly.
Spark index and MapStatus lengths reflect physical descriptors and can underestimate logical payloads for scheduling. Missing data surfaces as a native I/O error. There is no custom FetchFailedException translation, replication or recovery of an executor's registered memory. A live descriptor must stay on the original executor with its inode intact. File copying or migration invalidates this cleanup model. Test loss and retries before deployment.
