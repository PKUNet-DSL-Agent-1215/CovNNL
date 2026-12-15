#ifndef ASTRA_PACKET_CORE_H
#define ASTRA_PACKET_CORE_H

#include <cstdint>

enum PacketFlags : uint32_t {
    PacketWindow = 1,
    PacketVariableWindow = 2,
    PacketPacing = 4,
    PacketClamp = 8,
    PacketDcqcn = 16,
    PacketBatch = 32,
    PacketCapture = 64,
    PacketPfc = 128,
    PacketAdaptive = 256,
};

enum PacketStatus : uint32_t {
    PacketComplete = 0,
    PacketBudgetExceeded = 1,
    PacketPauseCycle = 2,
    PacketExcessivePause = 3,
    PacketBufferExhausted = 4,
    PacketNoProgress = 5,
    PacketCoreError = 6,
};

struct PacketConfig {
    uint64_t payload, data_header, ack_bytes;
    uint64_t alpha_period, decrease_period, recovery_period;
    uint64_t ai, hai, minimum, wall_ms;
    double gain, first_cnp;
    uint32_t fast_steps, flags;
};

struct PacketPort {
    uint64_t line, propagation, kmin, kmax, headroom;
    double pmax;
    uint32_t source, target, reverse, pause_shift;
};

struct PacketTask {
    uint64_t bytes, window, endpoint_rate, endpoint_alpha;
    uint32_t forward, forward_len, reverse, reverse_len, successors, successors_len, pending;
};

struct PacketCompletion {
    uint64_t start, finish, last_data, max_queue;
    uint32_t decreases, recoveries, queue_port, route_task;
};

struct PacketPortStats {
    uint64_t data_wire_bytes, ack_wire_bytes, pfc_wire_bytes, busy_ns;
    uint64_t peak_queue_bytes, queued_frames, queue_wait_frame_ns;
    uint64_t xoff, xon, paused_ns;
};

struct PacketResult {
    uint64_t time, first_pause, feedback, xoff, xon, switch_xoff, paused_ns, events;
    uint32_t first_pause_port, domain_port, status;
};

extern "C" void astra_packet_run(
    const PacketConfig*, const uint64_t* buffers, uint32_t nodes,
    const PacketPort*, uint32_t ports, const PacketTask*, uint32_t tasks,
    const uint32_t* indices, uint64_t checkpoint_ns,
    PacketCompletion*, PacketPortStats*, PacketResult*) noexcept;

#endif
