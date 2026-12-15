#pragma once

#include "bridge.hpp"
#include <array>
#include <astra-network-analytical/common/EventQueue.hh>

namespace astra_trace {
// EventQueue requires a positive first tick. Expose a zero-based clock.
constexpr uint64_t origin = 1;

struct Stream {
  const NetworkAnalytical::EventQueue &clock;
  TraceBatch sink;
  void *context;
  std::array<AstraRecord, 1024> buffer;
  size_t used = 0;

  Stream(const NetworkAnalytical::EventQueue &clock, TraceBatch sink,
         void *context)
      : clock(clock), sink(sink), context(context) {}

  void flush() noexcept {
    if (used != 0) {
      sink(context, buffer.data(), used);
      used = 0;
    }
  }
  void record(size_t task, uint32_t hop, TraceKind kind, size_t depth = 0,
              bool busy = false, int32_t src = 0, int32_t dst = 0) noexcept {
    buffer[used++] = {clock.get_current_time() - origin,
                      task,
                      hop,
                      kind,
                      busy,
                      src,
                      dst,
                      depth};
    if (used == buffer.size())
      flush();
  }
};

// One identity follows the original Chunk. A link keeps a copy until its
// release callback, which may run after the chunk has already arrived.
struct Hop {
  Stream *stream = nullptr;
  size_t task = 0;
  uint32_t index = 0;
  void record(TraceKind kind, size_t depth = 0, bool busy = false,
              int32_t src = 0, int32_t dst = 0) const noexcept {
    if (stream)
      stream->record(task, index, kind, depth, busy, src, dst);
  }
};
} // namespace astra_trace
