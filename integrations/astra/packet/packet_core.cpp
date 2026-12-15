// Routed DCQCN state carried through a dependency DAG in integer ns.
#include "packet_core.h"
#include "packet_rng.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <cmath>
#include <deque>
#include <chrono>
#include <limits>
#include <map>
#include <optional>
#include <utility>
#include <stdexcept>
#include <vector>

namespace packet {

using Tick = uint64_t;
constexpr Tick never = std::numeric_limits<Tick>::max();
constexpr unsigned missing = std::numeric_limits<unsigned>::max();
constexpr uint64_t reserve = 4096;
constexpr uint64_t resume_offset = 3072;
constexpr uint64_t pause_bytes = 2 + 20 + 9;

struct Config {
    uint64_t payload, data_header, ack_bytes;
    Tick alpha_period, decrease_period, recovery_period;
    unsigned fast_steps;
    uint64_t ai, hai, minimum;
    double gain, first_cnp;
    bool clamp, use_window, variable_window, pace, enabled, trains, capture, pfc;
    bool adaptive;
};

struct Packet {
    unsigned flow, hop = 0, ingress = missing, frames;
    uint64_t payload;
    uint32_t last_data_frame;
    bool ack = false, marked = false, endpoint = false;
};

struct Port {
    unsigned source, target, reverse;
    uint64_t line, kmin, kmax, headroom;
    Tick propagation, data_slot, ack_slot, payload_slot;
    double pmax;
    unsigned pause_shift;
    Tick ready = 0, wake = never;
    uint64_t queued = 0, ingress = 0;
    uint64_t inbound_on_wire = 0;
    uint64_t headroom_used = 0;
    bool requested_pause = false;
    unsigned pauses_in_flight = 0;
    uint64_t data_qps = 0;
    uint64_t train_share = never;
    Tick pause_arrival = never, paused_since = never, paused_total = 0;
    size_t next_flow = 0;
    std::vector<unsigned> flows;
    std::deque<Packet> fifo;
    std::deque<bool> pause_frames;
};

struct PortMeter {
    PacketPortStats totals{};
    std::deque<Tick> arrivals;
};

struct Buffer {
    uint64_t shared_capacity = 0, occupied = 0;
    uint64_t inbound_on_wire = 0;
    std::vector<unsigned> outgoing;
};

struct Route {
    std::vector<unsigned> forward, reverse;
    uint64_t window, endpoint_rate;
    Tick endpoint_alpha;
    unsigned task;
};

struct PairRoutes {
    // QP source ports are allocated for each endpoint pair in release order.
    size_t next = 0;
    std::vector<Route> choices;
};

struct Flow {
    unsigned route_group = missing;
    unsigned route_task = missing;
    std::vector<unsigned> forward, reverse;
    std::vector<unsigned> successors;
    uint64_t bytes, window, rate, target, sent = 0, acknowledged = 0;
    uint64_t credit_limit = 0, paced_frames = 1;
    Tick paced_slot = 0;
    uint64_t endpoint_rate = 0;
    Tick endpoint_alpha = 0, endpoint_issued = 0;
    Tick release = never, ready = 0, finish = never, recovery_due = never;
    Tick decrease_due = never;
    uint64_t train_limit = 1;
    uint64_t share_version = 0, shared_train_limit = never;
    Tick last_data = never;
    uint64_t max_queue = 0;
    unsigned queue_port = missing;
    unsigned stage = 0, decreases = 0, recoveries = 0;
    unsigned pending = 0;
    double alpha = 1.0;
    bool first = true, alpha_cnp = false, decrease_cnp = false;
};

enum Kind { release, local_complete, inject, arrival, port_ready, arrive_queue, ack_start, ack_finish,
            alpha, decrease, recovery, xoff_arrival, xon_arrival };
struct Event {
    Tick time;
    Kind kind;
    unsigned id;
    Packet packet{};
};

// Events are only added at or beyond the simulated clock. Use a monotone
// radix queue and retain FIFO insertion order among equal timestamps.
class Events {
public:
    bool empty() const { return count == 0; }

    void push(Event event) {
        if (event.time < last) {
            throw std::overflow_error("packet event clock overflow");
        }
        buckets[index(event.time)].push_back(event);
        ++count;
    }

    Tick next() {
        if (head == buckets[0].size()) {
            buckets[0].clear();
            head = 0;
            size_t next = 1;
            while (buckets[next].empty()) {
                ++next;
            }
            auto& pending = buckets[next];
            last = std::min_element(pending.begin(), pending.end(), [](const Event& a, const Event& b) {
                return a.time < b.time;
            })->time;
            for (const auto& event : pending) {
                buckets[index(event.time)].push_back(event);
            }
            pending.clear();
        }
        return buckets[0][head].time;
    }

    Event take() {
        --count;
        return buckets[0][head++];
    }

private:
    std::array<std::vector<Event>, 65> buckets;
    Tick last = 0;
    size_t head = 0, count = 0;

    unsigned index(Tick time) const {
        const auto difference = time ^ last;
        return difference ? 64 - __builtin_clzll(difference) : 0;
    }
};

Tick serialization(uint64_t bytes, uint64_t bps) {
    return bytes * 8'000'000'000ULL / bps;
}

Tick endpoint_serialization(uint64_t bytes, uint64_t bps) {
    const auto duration = (static_cast<unsigned __int128>(bytes) * 8'000'000'000ULL + bps - 1) / bps;
    if (duration >= never) {
        throw std::overflow_error("endpoint clock overflow");
    }
    return static_cast<Tick>(duration);
}

uint64_t shared(uint64_t occupancy) {
    return occupancy > reserve ? occupancy - reserve : 0;
}

class Network {
public:
    Config config{};
    std::vector<Buffer> buffers;
    std::vector<Port> ports;
    std::vector<Flow> flows;
    std::vector<PairRoutes> route_groups;
    std::vector<Tick> endpoint_available;

    void assign_routes() {
        std::map<std::pair<unsigned, unsigned>, unsigned> groups;
        for (unsigned task = 0; task < flows.size(); ++task) {
            auto& flow = flows[task];
            if (flow.forward.empty()) {
                continue;
            }
            ++transfers;
            const auto src = ports[flow.forward.front()].source;
            const auto dst = ports[flow.forward.back()].target;
            const auto [group, created] = groups.emplace(std::make_pair(src, dst), route_groups.size());
            if (created) {
                route_groups.emplace_back();
            }
            flow.route_group = group->second;
            route_groups[flow.route_group].choices.push_back({std::move(flow.forward), std::move(flow.reverse),
                                                             flow.window, flow.endpoint_rate, flow.endpoint_alpha, task});
        }
    }
    Tick first_pause = never;
    unsigned pause_ingress = missing;
    uint64_t processed = 0, marked_acks = 0;
    uint64_t xoff = 0, xon = 0, switch_xoff = 0;
    std::vector<PortMeter> meters;
    Tick max_paused = 0;
    Tick clock = 0;
    PacketStatus status = PacketComplete;
    unsigned domain_port = missing;
    using Wall = std::chrono::steady_clock;
    Wall::time_point deadline = Wall::time_point::max();
    bool checkpoint_mode = false;

    void start() {
        for (unsigned id = 0; id < flows.size(); ++id) {
            if (!flows[id].pending) {
                put(release, 0, id);
            }
        }
    }

    void advance(Tick until) {
        while (completed < flows.size() && status == PacketComplete
               && !events.empty() && events.next() <= until) {
            if (!(processed & 16383) && Wall::now() >= deadline) {
                status = PacketBudgetExceeded;
                break;
            }
            const auto event = events.take();
            ++processed;
            const auto now = event.time;
            clock = now;
            const auto id = event.id;
            switch (event.kind) {
            case release: {
                auto& flow = flows[id];
                flow.release = now;
                if (flow.route_group == missing) {
                    put(local_complete, now + flow.bytes, id);
                    break;
                }
                auto& group = route_groups[flow.route_group];
                auto& route = group.choices[group.next++];
                flow.route_task = route.task;
                flow.forward = std::move(route.forward);
                flow.reverse = std::move(route.reverse);
                flow.window = route.window;
                flow.endpoint_rate = route.endpoint_rate;
                flow.endpoint_alpha = route.endpoint_alpha;
                update_train_shares(flow, true);
                auto& port = ports[flow.forward.front()];
                flow.rate = flow.target = port.line;
                if (flow.endpoint_rate) {
                    flow.rate = flow.target = std::min(flow.endpoint_rate, port.line);
                    auto& available = endpoint_available[port.source];
                    flow.ready = std::max(available, now) + flow.endpoint_alpha;
                    available = flow.ready;
                    flow.endpoint_issued = flow.ready;
                } else if (config.trains && transfers == 1 && !checkpoint_mode) {
                    if (const auto finish = isolated(flow, now)) {
                        put(local_complete, *finish, id);
                        break;
                    }
                }
                if (config.trains) {
                    flow.train_limit = never;
                    for (auto edge : flow.forward) {
                        if (ports[edge].kmin) {
                            const auto bytes = config.adaptive ? ports[edge].kmin : ports[edge].kmin / 8;
                            flow.train_limit = std::min(
                                flow.train_limit,
                                std::max<uint64_t>(1, bytes / (config.payload + config.data_header)));
                        }
                    }
                    // Keep packet granularity if one train could consume the
                    // whole initial window before any ACK credit returns.
                    if (!config.adaptive && config.use_window && !flow.endpoint_rate
                        && flow.train_limit > flow.window / config.payload) {
                        flow.train_limit = 1;
                    }
                    if (flow.endpoint_rate && flow.rate < port.line) {
                        flow.train_limit = 1;
                    }
                }
                refresh_transport(flow);
                port.flows.push_back(id);
                consider_injection(flow.forward.front(), now);
                break;
            }
            case local_complete:
                complete(id, now);
                break;
            case inject:
                if (ports[id].wake == now) {
                    ports[id].wake = never;
                    send_next(id, now);
                }
                break;
            case arrival:
                if (accept(event.packet, now)) {
                    complete(event.packet.flow, now);
                }
                break;
            case port_ready:
                if (ports[id].ready == now) {
                    dispatch(id, now);
                }
                break;
            case arrive_queue:
            case ack_start:
                enqueue(id, event.packet, now);
                break;
            case ack_finish:
                if (acknowledge(event.packet, now)) {
                    complete(event.packet.flow, now);
                }
                break;
            case xoff_arrival:
            case xon_arrival:
                receive_pause(id, event.kind == xoff_arrival, now);
                break;
            case alpha:
            case decrease:
            case recovery:
                control(id, event.kind, now);
                break;
            }
        }
        if (until == never && completed != flows.size() && status == PacketComplete) {
            status = PacketNoProgress;
        }
        if (until == never && config.pfc) {
            for (unsigned id = 0; id < ports.size(); ++id) {
                const auto& port = ports[id];
                const auto total = port.paused_total + (port.paused_since == never ? 0 : clock - port.paused_since);
                max_paused = std::max(max_paused, total);
                if (status == PacketComplete && total > clock / 2) {
                    status = PacketExcessivePause;
                    domain_port = id;
                }
            }
        }
    }

    std::array<uint64_t, 5> checkpoint() const {
        std::array<uint64_t, 5> data{clock, 0, 0, 0, 0};
        for (const auto& flow : flows) {
            if (flow.finish == never) {
                data[1] += flow.sent > flow.acknowledged;
                data[2] += flow.sent - flow.acknowledged;
                data[4] += flow.recovery_due != never;
            }
        }
        for (const auto& port : ports) {
            data[3] += port.queued;
        }
        return data;
    }

private:
    Events events;
    size_t completed = 0, transfers = 0;
    uint64_t share_version = 1;
    random::Streams draws;

    void complete(unsigned id, Tick now) {
        auto& flow = flows[id];
        flow.finish = now;
        update_train_shares(flow, false);
        ++completed;
        for (auto successor : flow.successors) {
            if (!--flows[successor].pending) {
                put(release, now, successor);
            }
        }
    }

    void put(Kind kind, Tick now, unsigned id, Packet packet = {}) {
        events.push({now, kind, id, packet});
    }

    static void meter_wait(PacketPortStats& stats, Tick wait, uint64_t frames) {
        stats.queued_frames += frames;
        const auto room = never - stats.queue_wait_frame_ns;
        stats.queue_wait_frame_ns += wait > room / frames ? room : wait * frames;
    }

    // With no other transmitters and a proven bound below the switch
    // thresholds, advance an entire packet train using link-availability
    // and per-packet ACK times. Every credit still returns at its own tick.
    std::optional<Tick> isolated(Flow& flow, Tick start) {
        const uint64_t frames = (flow.bytes - 1) / config.payload + 1;
        const uint64_t credits = config.use_window
            ? std::min(frames, (std::max<uint64_t>(1, flow.window) - 1) / config.payload + 1)
            : frames;
        const auto limit = [&](const auto& path, uint64_t bytes, uint64_t other) {
            for (size_t hop = 1; hop < path.size(); ++hop) {
                const auto& port = ports[path[hop]];
                if (!port.kmax) {
                    continue;
                }
                const auto capacity = buffers[port.source].shared_capacity;
                if (credits > port.kmin / bytes || credits > capacity / (bytes + other)) {
                    return false;
                }
                const auto free = capacity - credits * (bytes + other);
                const auto shift = ports[ports[path[hop - 1]].reverse].pause_shift;
                if (shared(credits * bytes) >= (free >> shift)) {
                    return false;
                }
            }
            return true;
        };
        for (const auto id : flow.forward) {
            if (std::find(flow.reverse.begin(), flow.reverse.end(), id) != flow.reverse.end()) {
                return std::nullopt;
            }
        }
        const auto data = config.payload + config.data_header;
        if (!limit(flow.forward, data, config.ack_bytes)
            || !limit(flow.reverse, config.ack_bytes, data)) {
            return std::nullopt;
        }
        const uint64_t tail = (flow.bytes - 1) % config.payload + 1 + config.data_header;
        std::vector<Tick> forward_ready(flow.forward.size(), start);
        std::vector<Tick> reverse_ready(flow.reverse.size(), start);
        std::vector<Tick> returns(credits == frames ? 0 : credits, start);
        struct Queue {
            std::deque<std::pair<Tick, uint64_t>> pending;
            uint64_t bytes = 0;
        };
        std::vector<Queue> queues(meters.empty() ? 0 : ports.size());
        const auto serve = [&](unsigned id, Tick arrival, Tick& ready, Tick duration,
                               uint64_t bytes, bool ack, bool queued) {
            const auto begin = std::max(arrival, ready);
            ready = begin + duration;
            if (!meters.empty()) {
                auto& stats = meters[id].totals;
                stats.busy_ns += duration;
                (ack ? stats.ack_wire_bytes : stats.data_wire_bytes) += bytes;
                if (queued) {
                    auto& queue = queues[id];
                    while (!queue.pending.empty() && queue.pending.front().first <= arrival) {
                        queue.bytes -= queue.pending.front().second;
                        queue.pending.pop_front();
                    }
                    stats.peak_queue_bytes = std::max(stats.peak_queue_bytes, queue.bytes + bytes);
                    meter_wait(stats, begin - arrival, 1);
                    if (begin > arrival) {
                        queue.pending.emplace_back(begin, bytes);
                        queue.bytes += bytes;
                    }
                }
            }
            return ready + ports[id].propagation;
        };
        Tick finish = start;
        size_t slot = 0;
        for (uint64_t frame = 0; frame < frames; ++frame) {
            if (!(frame & 16383) && Wall::now() >= deadline) {
                status = PacketBudgetExceeded;
                return std::nullopt;
            }
            Tick arrival = returns.empty() ? start : returns[slot];
            for (size_t hop = 0; hop < forward_ready.size(); ++hop) {
                const auto id = flow.forward[hop];
                const auto& port = ports[id];
                const auto serialization_ns = frame + 1 == frames ? serialization(tail, port.line) : port.data_slot;
                arrival = serve(id, arrival, forward_ready[hop], serialization_ns,
                                frame + 1 == frames ? tail : data, false, hop != 0);
            }
            flow.last_data = arrival;
            for (size_t hop = 0; hop < reverse_ready.size(); ++hop) {
                const auto id = flow.reverse[hop];
                arrival = serve(id, arrival, reverse_ready[hop], ports[id].ack_slot,
                                config.ack_bytes, true, true);
            }
            finish = arrival;
            if (!returns.empty()) {
                returns[slot] = finish;
                if (++slot == returns.size()) {
                    slot = 0;
                }
            }
        }
        return finish;
    }

    Tick first_slot(const Packet& packet, const Port& port) const {
        if (packet.ack) {
            return port.ack_slot;
        }
        return packet.frames > 1 ? (packet.endpoint ? port.payload_slot : port.data_slot) : last_slot(packet, port);
    }

    Tick last_slot(const Packet& packet, const Port& port) const {
        if (packet.ack) {
            return port.ack_slot;
        }
        if (packet.endpoint) {
            return packet.last_data_frame == config.payload ? port.payload_slot
                : serialization(packet.last_data_frame, port.line);
        }
        return packet.last_data_frame == config.payload + config.data_header ? port.data_slot
            : serialization(packet.last_data_frame, port.line);
    }

    uint64_t wire(const Packet& packet) const {
        return packet.ack ? packet.frames * config.ack_bytes
            : packet.payload + (packet.endpoint ? 0 : packet.frames * config.data_header);
    }

    uint64_t frame_bytes(const Packet& packet) const {
        return packet.ack ? config.ack_bytes
            : config.payload + (packet.endpoint ? 0 : config.data_header);
    }

    uint64_t prefix_wire(const Packet& packet, uint64_t count) const {
        return count == packet.frames ? wire(packet) : count * frame_bytes(packet);
    }

    Packet split_prefix(Packet& remaining, unsigned count) const {
        auto prefix = remaining;
        prefix.frames = count;
        prefix.payload = count * config.payload;
        prefix.last_data_frame = frame_bytes(remaining);
        remaining.frames -= count;
        remaining.payload -= prefix.payload;
        return prefix;
    }

    uint64_t window_limit(const Flow& flow, uint64_t line) const {
        if (!config.variable_window) {
            return flow.window;
        }
        uint64_t product;
        if (!__builtin_mul_overflow(flow.window, flow.rate, &product)) {
            return std::max<uint64_t>(1, product / line);
        }
        const auto wide = static_cast<unsigned __int128>(flow.window) * flow.rate / line;
        return std::max<uint64_t>(1, static_cast<uint64_t>(std::min<unsigned __int128>(wide, never)));
    }

    void refresh_transport(Flow& flow) const {
        const auto line = ports[flow.forward.front()].line;
        flow.credit_limit = window_limit(flow, line);
        const auto rate = config.pace ? flow.rate : line;
        const auto frame = config.payload + (flow.endpoint_rate ? 0 : config.data_header);
        const auto floor = serialization(frame, rate);
        flow.paced_slot = flow.endpoint_rate ? endpoint_serialization(frame, rate) : floor;
        flow.paced_frames = std::max<Tick>(1, config.decrease_period / std::max<Tick>(1, floor));
        if (config.adaptive && config.use_window && !flow.endpoint_rate) {
            // A grouped ACK returns its credit at the tail. Leave room
            // for another equally sized group within the current window.
            flow.paced_frames = std::min(flow.paced_frames,
                std::max<uint64_t>(1, flow.credit_limit / config.payload / 2));
        }
    }

    bool allowed(const Flow& flow) const {
        return flow.sent < flow.bytes &&
            (flow.endpoint_rate || !config.use_window || flow.sent - flow.acknowledged < flow.credit_limit);
    }

    uint64_t payload_at(const Flow& flow) const {
        auto count = std::min(flow.train_limit, flow.paced_frames);
        if (config.use_window && !flow.endpoint_rate) {
            const auto available = flow.credit_limit - (flow.sent - flow.acknowledged);
            count = std::min(count, (available - 1) / config.payload + 1);
        }
        return std::min(config.payload * count, flow.bytes - flow.sent);
    }

    void update_train_shares(const Flow& flow, bool starts) {
        if (!config.adaptive || flow.forward.empty()) {
            return;
        }
        ++share_version;
        const auto frame = config.payload + config.data_header;
        for (const auto edge : flow.forward) {
            auto& port = ports[edge];
            if (port.kmin) {
                port.data_qps = starts ? port.data_qps + 1 : port.data_qps - 1;
                port.train_share = std::max<uint64_t>(1,
                    port.kmin / std::max<uint64_t>(1, port.data_qps) / frame);
            }
        }
    }

    uint64_t before_shared_ecn(Flow& flow, uint64_t count) const {
        // Allow all active QPs to contribute one train without exceeding
        // the first marking threshold in aggregate.
        if (flow.share_version != share_version) {
            flow.shared_train_limit = never;
            for (const auto edge : flow.forward) {
                flow.shared_train_limit = std::min(flow.shared_train_limit, ports[edge].train_share);
            }
            flow.share_version = share_version;
        }
        return std::min(count, flow.shared_train_limit);
    }

    static uint64_t frames_before(Tick boundary, Tick now, Tick interval) {
        if (boundary == never) {
            return never;
        }
        return boundary <= now ? 1 : 1 + (boundary - now - 1) / std::max<Tick>(1, interval);
    }

    uint64_t train_before_pause(const Port& port, uint64_t requested, uint64_t frame,
                                Tick now, Tick slot) const {
        if (config.adaptive && requested > 1) {
            if (port.pauses_in_flight == 1 && port.pause_arrival != never) {
                requested = std::min(requested, frames_before(port.pause_arrival, now, slot));
            } else if (port.requested_pause || port.pauses_in_flight) {
                // The exact next XOFF time is unavailable for a queued
                // control frame or overlapping in-flight pauses.
                return 1;
            }
        }
        const auto& receive = ports[port.reverse];
        if (!config.pfc || !receive.kmax || requested <= 1) {
            return requested;
        }
        const auto& buffer = buffers[port.target];
        // Bytes already serialized by any ingress can reduce the shared
        // threshold before this train reaches the receiver. Around the
        // threshold, restrict trains to one one-way link BDP so a train
        // cannot occupy the transmitter for more than control propagation.
        const auto occupied = buffer.occupied + buffer.inbound_on_wire;
        const auto free = buffer.shared_capacity > occupied ? buffer.shared_capacity - occupied : 0;
        const auto limit = (free >> receive.pause_shift) + reserve;
        const auto one_way = receive.headroom / 3;
        const auto demand = port.ingress + port.inbound_on_wire + one_way + frame;
        if (limit > demand && limit - demand >= requested * frame) {
            return requested;
        }
        const auto quantum = std::max<uint64_t>(1, one_way / frame);
        return std::min(requested, limit > demand ? std::max(quantum, (limit - demand) / frame) : quantum);
    }

    void consider_injection(unsigned id, Tick now) {
        auto& port = ports[id];
        if (port.flows.empty() || !port.fifo.empty() || port.paused_since != never || !port.pause_frames.empty()) {
            return;
        }
        const auto earliest = std::max(port.ready, now);
        if (port.wake <= earliest) {
            return;
        }
        Tick next = never;
        for (const auto flow_id : port.flows) {
            const auto& flow = flows[flow_id];
            if (allowed(flow)) {
                if (flow.ready <= earliest) {
                    next = earliest;
                    break;
                }
                next = std::min(next, flow.ready);
            }
        }
        if (next < port.wake) {
            port.wake = next;
            put(inject, next, id);
        }
    }

    void send_next(unsigned id, Tick now) {
        auto& port = ports[id];
        if (port.ready <= now && port.fifo.empty() && port.paused_since == never && port.pause_frames.empty()) {
            auto next = port.next_flow;
            const auto count = port.flows.size();
            for (size_t remaining = count; remaining != 0; --remaining) {
                const auto chosen = next;
                next = chosen + 1 == count ? 0 : chosen + 1;
                const unsigned flow_id = port.flows[chosen];
                auto& flow = flows[flow_id];
                if (flow.ready > now || !allowed(flow)) {
                    continue;
                }
                const auto pacing = config.pace ? flow.rate : port.line;
                auto bytes = payload_at(flow);
                const auto header = flow.endpoint_rate ? 0 : config.data_header;
                const auto frame = config.payload + header;
                const auto wire_slot = flow.endpoint_rate ? port.payload_slot : port.data_slot;
                auto cap = train_before_pause(port, (bytes - 1) / config.payload + 1, frame, now, wire_slot);
                if (config.adaptive && cap > 1) {
                    cap = before_shared_ecn(flow, cap);
                    const auto change_at = std::min(flow.recovery_due,
                        flow.decrease_cnp ? flow.decrease_due : never);
                    cap = std::min(cap, frames_before(change_at, now, flow.paced_slot));
                }
                bytes = std::min(bytes, cap * config.payload);
                const auto count = (bytes - 1) / config.payload;
                const auto last = bytes - count * config.payload + header;
                Packet packet{flow_id, 0, missing, static_cast<unsigned>(count + 1), bytes, static_cast<uint32_t>(last)};
                packet.endpoint = flow.endpoint_rate != 0;
                flow.sent += bytes;
                if (flow.sent == flow.bytes) {
                    port.flows.erase(port.flows.begin() + chosen);
                    port.next_flow = chosen == port.flows.size() ? 0 : chosen;
                } else {
                    port.next_flow = next;
                }
                const auto last_paced = last == frame ? flow.paced_slot
                    : (packet.endpoint ? endpoint_serialization(last, pacing) : serialization(last, pacing));
                flow.ready = now + count * flow.paced_slot + last_paced;
                transmit(id, packet, now);
                return;
            }
        }
        consider_injection(id, now);
    }

    uint64_t pause_threshold(const Port& ingress, const Buffer& buffer) const {
        const auto free = buffer.occupied < buffer.shared_capacity
            ? buffer.shared_capacity - buffer.occupied : 0;
        return free >> ports[ingress.reverse].pause_shift;
    }

    void note_first_pause(unsigned ingress, Tick now) {
        if (first_pause == never) {
            first_pause = now;
            pause_ingress = ingress;
        }
    }

    void send_pause(unsigned ingress, bool pause, Tick now) {
        auto& incoming = ports[ingress];
        auto& egress = ports[incoming.reverse];
        incoming.requested_pause = pause;
        // The reference allocates a random stream for the IPv4 ID of each
        // control frame; it has no influence on routing or priority.
        draws.next();
        egress.pause_frames.push_back(pause);
        if (egress.ready <= now) {
            dispatch(incoming.reverse, now);
        }
    }

    bool admit(unsigned ingress, const Packet& packet, uint64_t bytes, Tick now) {
        auto& incoming = ports[ingress];
        auto& buffer = buffers[incoming.target];
        const auto current = shared(incoming.ingress);
        const auto after = shared(incoming.ingress + bytes);
        const auto change = after - current;
        const auto free = buffer.occupied < buffer.shared_capacity
            ? buffer.shared_capacity - buffer.occupied : 0;
        const auto shift = ports[incoming.reverse].pause_shift;
        if (change < free && after < ((free - change) >> shift)) {
            incoming.ingress += bytes;
            buffer.occupied += change;
            return true;
        }
        // At the threshold preserve per-frame admission. A batch may span
        // the shared region and headroom rather than fitting in either.
        const auto full = packet.ack ? config.ack_bytes : config.payload + (packet.endpoint ? 0 : config.data_header);
        const auto tail = packet.ack ? config.ack_bytes : packet.last_data_frame;
        const auto room = ports[incoming.reverse].headroom;
        for (unsigned frame = 0; frame < packet.frames; ++frame) {
            const auto size = frame + 1 == packet.frames ? tail : full;
            const auto used = shared(incoming.ingress);
            const auto threshold = pause_threshold(incoming, buffer);
            if (size + incoming.headroom_used > room && size + used > threshold) {
                status = PacketBufferExhausted;
                domain_port = ingress;
                return false;
            }
            if (shared(incoming.ingress + size) > threshold) {
                incoming.headroom_used += size;
            } else {
                incoming.ingress += size;
                buffer.occupied += shared(incoming.ingress) - used;
            }
            if (!incoming.requested_pause && (incoming.headroom_used
                || shared(incoming.ingress) >= pause_threshold(incoming, buffer))) {
                note_first_pause(ingress, now);
                send_pause(ingress, true, now);
            }
        }
        return true;
    }

    void enqueue(unsigned id, Packet packet, Tick now) {
        auto& port = ports[id];
        const auto bytes = wire(packet);
        if (config.pfc && packet.ingress != missing) {
            auto& incoming = ports[packet.ingress];
            if (ports[incoming.reverse].kmax) {
                incoming.inbound_on_wire -= bytes;
                buffers[incoming.target].inbound_on_wire -= bytes;
            }
        }
        if (port.kmax && packet.ingress != missing) {
            if (config.pfc) {
                if (!admit(packet.ingress, packet, bytes, now)) {
                    return;
                }
            } else {
                auto& incoming = ports[packet.ingress];
                auto& buffer = buffers[port.source];
                const auto current = shared(incoming.ingress);
                incoming.ingress += bytes;
                const auto after = shared(incoming.ingress);
                buffer.occupied += after - current;
                if (first_pause == never && after >= pause_threshold(incoming, buffer)) {
                    note_first_pause(packet.ingress, now);
                }
            }
        }
        port.fifo.push_back(packet);
        port.queued += bytes;
        if (!meters.empty()) {
            auto& meter = meters[id];
            meter.arrivals.push_back(now);
            meter.totals.peak_queue_bytes = std::max(meter.totals.peak_queue_bytes, port.queued);
        }
        if (config.capture && port.kmax && !packet.ack) {
            auto& flow = flows[packet.flow];
            if (port.queued > flow.max_queue) {
                flow.max_queue = port.queued;
                flow.queue_port = id;
            }
        }
        if (port.ready <= now) {
            dispatch(id, now);
        }
        if (config.pfc && port.paused_since != never && packet.ingress != missing
            && ports[packet.ingress].paused_since != never) {
            check_cycle(packet.ingress);
        }
    }

    void dispatch(unsigned id, Tick now) {
        auto& port = ports[id];
        if (!port.pause_frames.empty()) {
            const bool pause = port.pause_frames.front();
            port.pause_frames.pop_front();
            port.ready = now + serialization(pause_bytes, port.line);
            if (!meters.empty()) {
                meters[id].totals.pfc_wire_bytes += pause_bytes;
                meters[id].totals.busy_ns += port.ready - now;
            }
            put(port_ready, port.ready, id);
            const auto arrival = port.ready + port.propagation;
            if (config.adaptive && pause) {
                auto& upstream = ports[port.reverse];
                if (!upstream.pauses_in_flight++) {
                    upstream.pause_arrival = arrival;
                }
            }
            put(pause ? xoff_arrival : xon_arrival, arrival, port.reverse);
            return;
        }
        if (port.paused_since != never) {
            return;
        }
        if (port.fifo.empty()) {
            consider_injection(id, now);
            return;
        }
        auto& queued = port.fifo.front();
        auto packet = queued;
        const auto frame = frame_bytes(packet);
        auto cap = train_before_pause(port, packet.frames, frame, now, first_slot(packet, port));
        if (config.adaptive && cap > 1 && port.kmax && packet.ingress != missing) {
            const auto& incoming = ports[packet.ingress];
            if (!packet.ack && port.queued - frame > port.kmin) {
                // A drain can move the remaining frames into a different
                // ECN band. Let the next dequeue sample it again.
                const auto boundary = port.queued - frame > port.kmax ? port.kmax : port.kmin;
                cap = std::min(cap, (port.queued - boundary - 1) / frame);
            }
            if (cap > 1 && incoming.requested_pause) {
                cap = before_resume(port.source, incoming, packet, cap);
            }
        }
        const bool split = cap < packet.frames;
        if (split) {
            packet = split_prefix(queued, cap);
        } else {
            port.fifo.pop_front();
        }
        if (!meters.empty()) {
            auto& meter = meters[id];
            meter_wait(meter.totals, now - meter.arrivals.front(), packet.frames);
            if (!split) {
                meter.arrivals.pop_front();
            }
        }
        const auto bytes = wire(packet);
        port.queued -= bytes;
        if (port.kmax && packet.ingress != missing) {
            auto& incoming = ports[packet.ingress];
            auto& buffer = buffers[port.source];
            const auto current = shared(incoming.ingress);
            const auto headroom = std::min(bytes, incoming.headroom_used);
            incoming.headroom_used -= headroom;
            incoming.ingress -= bytes - headroom;
            buffer.occupied -= current - shared(incoming.ingress);
            const bool ce = marked(port, packet);
            if (!packet.ack) {
                packet.marked |= ce;
            }
            if (incoming.requested_pause && incoming.headroom_used == 0) {
                const auto used = shared(incoming.ingress);
                if (used == 0 || used + resume_offset <= pause_threshold(incoming, buffer)) {
                    send_pause(packet.ingress, false, now);
                }
            }
        }
        transmit(id, packet, now);
    }

    uint64_t before_resume(unsigned node, const Port& ingress, const Packet& packet, uint64_t cap) const {
        const auto& buffer = buffers[node];
        const auto used = shared(ingress.ingress);
        const auto resumes = [&](uint64_t count) {
            const auto bytes = prefix_wire(packet, count);
            if (bytes < ingress.headroom_used) {
                return false;
            }
            const auto remaining = shared(ingress.ingress - (bytes - ingress.headroom_used));
            const auto occupied = buffer.occupied - (used - remaining);
            const auto free = buffer.shared_capacity > occupied ? buffer.shared_capacity - occupied : 0;
            return remaining == 0 || remaining + resume_offset <= (free >> ports[ingress.reverse].pause_shift);
        };
        if (!resumes(cap)) {
            return cap;
        }
        // Stop immediately before the first frame that can trigger XON,
        // then let that one frame run at its own dequeue instant.
        uint64_t left = 1, right = cap;
        while (left < right) {
            const auto mid = left + (right - left) / 2;
            if (resumes(mid)) {
                right = mid;
            } else {
                left = mid + 1;
            }
        }
        return std::max<uint64_t>(1, left - 1);
    }

    void check_cycle(unsigned start) {
        std::vector<bool> seen(ports.size());
        std::vector<unsigned> visit{start};
        seen[start] = true;
        while (!visit.empty()) {
            const auto incoming = visit.back();
            visit.pop_back();
            for (const auto id : buffers[ports[incoming].target].outgoing) {
                const auto& port = ports[id];
                if (port.paused_since == never || (seen[id] && id != start)) {
                    continue;
                }
                if (std::any_of(port.fifo.begin(), port.fifo.end(), [incoming](const Packet& queued) {
                    return queued.ingress == incoming;
                })) {
                    if (id == start) {
                        status = PacketPauseCycle;
                        domain_port = start;
                        return;
                    }
                    seen[id] = true;
                    visit.push_back(id);
                }
            }
        }
    }

    void receive_pause(unsigned id, bool pause, Tick now) {
        auto& port = ports[id];
        if (pause) {
            if (config.adaptive) {
                --port.pauses_in_flight;
                port.pause_arrival = never;
            }
            if (port.paused_since == never) {
                port.paused_since = now;
                port.wake = never;
                ++xoff;
                if (!meters.empty()) {
                    ++meters[id].totals.xoff;
                }
                switch_xoff += port.kmax != 0;
                check_cycle(id);
            }
        } else if (port.paused_since != never) {
            port.paused_total += now - port.paused_since;
            port.paused_since = never;
            ++xon;
            if (!meters.empty()) {
                ++meters[id].totals.xon;
            }
            if (port.ready <= now) {
                dispatch(id, now);
            }
        }
    }

    bool marked(const Port& port, const Packet& packet) {
        if (port.queued > port.kmax) {
            return true;
        }
        if (port.queued <= port.kmin) {
            return false;
        }
        auto probability = port.pmax * double(port.queued - port.kmin) / (port.kmax - port.kmin);
        const auto count = packet.frames;
        if (count > 1) {
            probability = -std::expm1(count * std::log1p(-probability));
        }
        return draws.next() < probability;
    }

    void transmit(unsigned id, Packet packet, Tick now) {
        auto& port = ports[id];
        if (config.pfc && ports[port.reverse].kmax) {
            const auto bytes = wire(packet);
            port.inbound_on_wire += bytes;
            buffers[port.target].inbound_on_wire += bytes;
        }
        packet.ingress = id;
        ++packet.hop;
        const auto first = first_slot(packet, port);
        port.ready = now + (packet.frames - 1) * first + last_slot(packet, port);
        if (!meters.empty()) {
            auto& totals = meters[id].totals;
            (packet.ack ? totals.ack_wire_bytes : totals.data_wire_bytes) += wire(packet);
            totals.busy_ns += port.ready - now;
        }
        put(port_ready, port.ready, id);
        put(arrival, now + first + port.propagation, id, packet);
    }

    Tick tail_delay(const Packet& packet, const Port& port) const {
        if (packet.frames == 1) {
            return 0;
        }
        return (packet.frames - 2) * first_slot(packet, port) + last_slot(packet, port);
    }

    uint64_t admission_prefix(const Port& ingress, const Port& egress, const Packet& packet) const {
        if (!egress.kmax) {
            return packet.frames;
        }
        const auto bytes = wire(packet);
        auto limit = bytes;
        if (!packet.ack && egress.queued <= egress.kmax) {
            const auto boundary = egress.queued <= egress.kmin ? egress.kmin : egress.kmax;
            limit = std::min(limit, boundary - egress.queued);
        }
        if (ingress.requested_pause) {
            const auto room = ports[ingress.reverse].headroom;
            limit = std::min(limit, room > ingress.headroom_used ? room - ingress.headroom_used : 0);
        } else {
            const auto& buffer = buffers[egress.source];
            const auto free = buffer.shared_capacity > buffer.occupied
                ? buffer.shared_capacity - buffer.occupied : 0;
            const auto shift = ports[ingress.reverse].pause_shift;
            const auto current = shared(ingress.ingress);
            const auto after = shared(ingress.ingress + limit);
            const auto increase = after - current;
            if (increase >= free || after >= ((free - increase) >> shift)) {
                const auto scale = uint64_t{1} << shift;
                // For new shared use q, stay below (free - (q - current)) / scale.
                const auto space = free + current;
                if (space < scale) {
                    return 1;
                }
                const auto max_shared = (space - scale) / (scale + 1);
                const auto total = reserve + max_shared;
                limit = std::min(limit, total > ingress.ingress ? total - ingress.ingress : 0);
            }
        }
        return limit >= bytes ? packet.frames : std::max<uint64_t>(1, limit / frame_bytes(packet));
    }

    bool accept(Packet packet, Tick now) {
        auto& flow = flows[packet.flow];
        const auto& route = packet.ack ? flow.reverse : flow.forward;
        if (packet.hop < route.size()) {
            const auto next = route[packet.hop];
            const auto& ingress = ports[packet.ingress];
            if (config.adaptive && packet.frames > 1) {
                const auto prefix = admission_prefix(ingress, ports[next], packet);
                if (prefix < packet.frames) {
                    // The suffix returns at its original first arrival, so
                    // contention and intervening control events can change the
                    // next admission decision.
                    auto suffix = packet;
                    packet = split_prefix(suffix, prefix);
                    put(arrival, now + (prefix - 1) * first_slot(packet, ingress)
                        + first_slot(suffix, ingress), packet.ingress, suffix);
                }
            }
            const auto contiguous = tail_delay(packet, ports[next]);
            const auto tail = tail_delay(packet, ingress);
            if (tail > contiguous) {
                // An atomic train may only start once its contiguous service
                // cannot overtake the arrival of its last frame. The port can
                // serve other traffic during the gap.
                put(arrive_queue, now + tail - contiguous, next, packet);
            } else {
                enqueue(next, packet, now);
            }
            return false;
        }
        if (!packet.ack) {
            auto start = now + tail_delay(packet, ports[packet.ingress]);
            if (packet.endpoint && flow.acknowledged + packet.payload == flow.bytes) {
                start = std::max(start, flow.endpoint_issued + endpoint_serialization(flow.bytes, flow.rate));
            }
            if (flow.last_data == never || start > flow.last_data) {
                flow.last_data = start;
            }
            if (packet.endpoint) {
                if (start != now) {
                    put(ack_finish, start, packet.flow, packet);
                    return false;
                }
                return acknowledge(packet, now);
            }
            packet.ack = true;
            packet.hop = 0;
            packet.ingress = missing;
            if (start == now) {
                enqueue(flow.reverse.front(), packet, now);
            } else {
                put(ack_start, start, flow.reverse.front(), packet);
            }
            return false;
        }
        const auto end = now + tail_delay(packet, ports[packet.ingress]);
        if (end > now) {
            put(ack_finish, end, packet.flow, packet);
            return false;
        }
        return acknowledge(packet, now);
    }

    bool acknowledge(const Packet& packet, Tick now) {
        auto& flow = flows[packet.flow];
        flow.acknowledged += packet.payload;
        if (packet.marked) {
            ++marked_acks;
            if (config.enabled) {
                feedback(packet.flow, now);
            }
        }
        const bool complete = flow.acknowledged == flow.bytes;
        consider_injection(flow.forward.front(), now);
        return complete;
    }

    void feedback(unsigned id, Tick now) {
        auto& flow = flows[id];
        flow.alpha_cnp = flow.decrease_cnp = true;
        if (flow.first) {
            flow.alpha = 1.0;
            flow.alpha_cnp = false;
            flow.rate = flow.target = uint64_t(config.first_cnp * flow.rate);
            refresh_transport(flow);
            flow.first = false;
            put(alpha, now + config.alpha_period, id);
            flow.decrease_due = now + config.decrease_period + 1;
            put(decrease, flow.decrease_due, id);
        }
    }

    void control(unsigned id, Kind kind, Tick now) {
        auto& flow = flows[id];
        if (flow.finish != never) {
            return;
        }
        if (kind == alpha) {
            flow.alpha = (1 - config.gain) * flow.alpha + (flow.alpha_cnp ? config.gain : 0.0);
            flow.alpha_cnp = false;
            put(alpha, now + config.alpha_period, id);
        } else if (kind == decrease) {
            flow.decrease_due = now + config.decrease_period;
            put(decrease, flow.decrease_due, id);
            if (flow.decrease_cnp) {
                if (config.clamp || flow.stage) {
                    flow.target = flow.rate;
                }
                flow.rate = std::max(config.minimum, uint64_t(flow.rate * (1 - flow.alpha / 2)));
                refresh_transport(flow);
                flow.stage = 0;
                flow.decrease_cnp = false;
                ++flow.decreases;
                flow.recovery_due = now + config.recovery_period;
                put(recovery, flow.recovery_due, id);
            }
        } else if (flow.recovery_due == now) {
            if (flow.stage >= config.fast_steps) {
                const auto increment = flow.stage == config.fast_steps ? config.ai : config.hai;
                flow.target = std::min(ports[flow.forward.front()].line, flow.target + increment);
            }
            flow.rate = flow.rate / 2 + flow.target / 2;
            refresh_transport(flow);
            ++flow.stage;
            ++flow.recoveries;
            flow.recovery_due = now + config.recovery_period;
            put(recovery, flow.recovery_due, id);
        }
    }
};

}  // namespace packet

extern "C" void astra_packet_run(
    const PacketConfig* spec, const uint64_t* buffers, uint32_t nodes,
    const PacketPort* ports, uint32_t num_ports, const PacketTask* tasks, uint32_t num_tasks,
    const uint32_t* indices, uint64_t cut, PacketCompletion* times, PacketPortStats* port_stats,
    PacketResult* out) noexcept {
    using namespace packet;
    *out = {0, never, 0, 0, 0, 0, 0, 0, missing, missing, PacketCoreError};
    try {
        Network model;
        const auto flag = [spec](PacketFlags bit) { return (spec->flags & bit) != 0; };
        model.config = {
            spec->payload, spec->data_header, spec->ack_bytes,
            spec->alpha_period, spec->decrease_period, spec->recovery_period,
            spec->fast_steps, spec->ai, spec->hai, spec->minimum, spec->gain, spec->first_cnp,
            flag(PacketClamp), flag(PacketWindow), flag(PacketVariableWindow), flag(PacketPacing),
            flag(PacketDcqcn), flag(PacketBatch), flag(PacketCapture), flag(PacketPfc),
            flag(PacketAdaptive),
        };
        if (spec->wall_ms) {
            model.deadline = Network::Wall::now() + std::chrono::milliseconds(spec->wall_ms);
        }
        model.buffers.resize(nodes);
        model.endpoint_available.resize(nodes);
        for (uint32_t i = 0; i < nodes; ++i) {
            model.buffers[i].shared_capacity = buffers[i];
        }
        model.ports.resize(num_ports);
        if (port_stats) {
            model.meters.resize(num_ports);
        }
        for (uint32_t i = 0; i < num_ports; ++i) {
            const auto& input = ports[i];
            auto& port = model.ports[i];
            port.source = input.source;
            port.target = input.target;
            port.reverse = input.reverse;
            port.line = input.line;
            port.propagation = input.propagation;
            port.kmin = input.kmin;
            port.kmax = input.kmax;
            port.headroom = input.headroom;
            port.pmax = input.pmax;
            port.pause_shift = input.pause_shift;
            port.data_slot = serialization(spec->payload + spec->data_header, port.line);
            port.ack_slot = serialization(spec->ack_bytes, port.line);
            port.payload_slot = serialization(spec->payload, port.line);
            if (model.config.pfc) {
                model.buffers[port.source].outgoing.push_back(i);
            }
        }
        const auto copy = [indices](uint32_t start, uint32_t length, auto& values) {
            if (length) {
                values.assign(indices + start, indices + start + length);
            }
        };
        model.flows.resize(num_tasks);
        for (uint32_t i = 0; i < num_tasks; ++i) {
            const auto& input = tasks[i];
            auto& flow = model.flows[i];
            flow.bytes = input.bytes;
            flow.window = input.window;
            flow.endpoint_rate = input.endpoint_rate;
            flow.endpoint_alpha = input.endpoint_alpha;
            flow.pending = input.pending;
            copy(input.forward, input.forward_len, flow.forward);
            copy(input.reverse, input.reverse_len, flow.reverse);
            copy(input.successors, input.successors_len, flow.successors);
        }
        model.assign_routes();
        model.checkpoint_mode = cut != never;
        model.start();
        if (cut != never) {
            model.advance(cut);
            Network restored = model;
            model = std::move(restored);
        }
        model.advance(never);
        for (uint32_t i = 0; i < num_tasks; ++i) {
            const auto& flow = model.flows[i];
            times[i] = {flow.release, flow.finish, flow.last_data, flow.max_queue,
                        flow.decreases, flow.recoveries, flow.queue_port, flow.route_task};
        }
        if (port_stats) {
            for (uint32_t i = 0; i < num_ports; ++i) {
                const auto& port = model.ports[i];
                auto totals = model.meters[i].totals;
                if (port.ready > model.clock) {
                    totals.busy_ns -= port.ready - model.clock;
                }
                totals.paused_ns = port.paused_total
                    + (port.paused_since == never ? 0 : model.clock - port.paused_since);
                port_stats[i] = totals;
            }
        }
        *out = {model.clock, model.first_pause, model.marked_acks, model.xoff, model.xon,
                model.switch_xoff, model.max_paused, model.processed,
                model.pause_ingress, model.domain_port, model.status};
    } catch (...) {
        // The C ABI never exposes a native exception to the Rust caller.
    }
}
