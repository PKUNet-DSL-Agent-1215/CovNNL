#pragma once

#include <cstddef>
#include <cstdint>

// C ABI shared with src/simulation/astra.rs. All input slices are borrowed for one call.
struct AstraDimension {
  int32_t kind, count;
  double bandwidth, latency;
};
struct AstraLink {
  int32_t src, dst;
  double bandwidth, latency;
};
struct AstraNetwork {
  const AstraDimension *dimensions;
  size_t dimension_count;
  const AstraLink *links;
  size_t link_count;
  int32_t fabric_devices;
  bool aware;
};
struct AstraTask {
  const int32_t *path; // Complete device path for an explicit fabric.
  size_t path_len;
  const size_t *successors;
  size_t successor_count, predecessors;
  uint64_t bytes, duration_ns;
  int32_t src, dst;
  size_t dimension;
};

enum class TraceKind : uint8_t {
  TaskStart,
  TaskFinish,
  LinkRequest,
  Enqueue,
  Dequeue,
  TxStart,
  TxEnd,
  HopArrival
};
struct AstraRecord {
  uint64_t time_ns;
  size_t task;
  uint32_t hop;
  TraceKind kind;
  bool link_busy;
  int32_t src, dst; // Physical endpoints on LinkRequest.
  size_t queue_depth;
};
using TraceBatch = void (*)(void *, const AstraRecord *, size_t);
extern "C" uint64_t astra_run(const AstraNetwork *, const AstraTask *, size_t,
                              TraceBatch, void *);
