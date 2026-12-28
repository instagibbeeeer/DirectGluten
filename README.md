# DirectGluten

Experimental RDMA shuffle for Apache Gluten’s Velox backend. Hash and sort writers stream serialized partitions into reusable registered memory. Spark distributes small descriptors, and reducers fetch the payload with libibverbs RDMA READ. When the pool fills, the map falls back to a normal shuffle file.

## Native benchmark

Median and p95 time to publish and read 4 MiB across four partitions, with 20 warmups and 200 measured iterations per mode.

| Path | Median | p95 |
|---|---:|---:|
| Same runtime | 2.76 ms | 4.85 ms |
| TCP loopback | 4.71 ms | 7.88 ms |
| File-backed mmap + TCP loopback | 5.64 ms | 7.95 ms |

<img width="1360" height="524" alt="flamegraph" src="https://github.com/user-attachments/assets/ef32b182-fb82-4bdf-9969-ac51b6de2209" />
