#include "trace.hpp"
#include <astra-network-analytical/congestion_aware/FullyConnected.hh>
#include <astra-network-analytical/congestion_aware/Ring.hh>
#include <astra-network-analytical/congestion_aware/Switch.hh>
#include <astra-network-analytical/congestion_unaware/FullyConnected.hh>
#include <astra-network-analytical/congestion_unaware/Ring.hh>
#include <astra-network-analytical/congestion_unaware/Switch.hh>

namespace aware = NetworkAnalyticalCongestionAware;
namespace unaware = NetworkAnalyticalCongestionUnaware;
using NetworkAnalytical::EventQueue;

namespace {
template <class Base, class Ring, class Switch, class FullyConnected>
std::unique_ptr<Base> dimension(const AstraDimension &d) {
  if (d.kind == 0)
    return std::make_unique<Ring>(d.count, d.bandwidth, d.latency,
                                  d.count != 2);
  if (d.kind == 1)
    return std::make_unique<Switch>(d.count, d.bandwidth, d.latency);
  return std::make_unique<FullyConnected>(d.count, d.bandwidth, d.latency);
}

struct Run;
struct Task {
  Run &run;
  const AstraTask &spec;
  size_t index, pending;
};

// The adapter submits ready tasks on the upstream clock. Each network send
// enters ASTRA once with its full route and has one terminal callback.
struct Run {
  std::shared_ptr<EventQueue> queue = std::make_shared<EventQueue>();
  astra_trace::Stream trace;
  std::unique_ptr<aware::BasicTopology> topology;
  std::vector<std::shared_ptr<aware::Device>> fabric;
  std::vector<std::unique_ptr<unaware::BasicTopology>> estimators;
  std::vector<Task> tasks;

  Run(const AstraNetwork &network, TraceBatch sink, void *context)
      : trace(*queue, sink, context) {
    if (network.aware)
      aware::Topology::set_event_queue(queue);
    for (size_t i = 0; i < network.dimension_count; ++i) {
      const auto &d = network.dimensions[i];
      if (network.aware)
        topology = dimension<aware::BasicTopology, aware::Ring, aware::Switch,
                             aware::FullyConnected>(d);
      else
        estimators.push_back(
            dimension<unaware::BasicTopology, unaware::Ring, unaware::Switch,
                      unaware::FullyConnected>(d));
    }
    for (int32_t i = 0; i < network.fabric_devices; ++i)
      fabric.push_back(std::make_shared<aware::Device>(i));
    for (size_t i = 0; i < network.link_count; ++i) {
      const auto &e = network.links[i];
      fabric[e.src]->connect(e.dst, e.bandwidth, e.latency);
    }
  }

  static void start(void *arg) {
    auto &task = *static_cast<Task *>(arg);
    auto &run = task.run;
    const auto &op = task.spec;
    run.trace.record(task.index, 0, TraceKind::TaskStart);
    if (op.bytes == 0 || !run.estimators.empty()) {
      const auto delay =
          op.bytes == 0
              ? op.duration_ns
              : run.estimators[op.dimension]->send(op.src, op.dst, op.bytes);
      run.queue->schedule_event(run.queue->get_current_time() + delay, finish,
                                arg);
      return;
    }

    aware::Route route;
    if (run.topology) {
      route = run.topology->route(op.src, op.dst);
    } else {
      for (size_t i = 0; i < op.path_len; ++i)
        route.push_back(run.fabric[op.path[i]]);
    }
    auto chunk =
        std::make_unique<aware::Chunk>(op.bytes, std::move(route), finish, arg);
    chunk->trace_hop = {&run.trace, task.index, 0};
    if (run.topology)
      run.topology->send(std::move(chunk));
    else
      run.fabric[op.src]->send(std::move(chunk));
  }

  static void finish(void *arg) {
    auto &task = *static_cast<Task *>(arg);
    task.run.trace.record(task.index, 0, TraceKind::TaskFinish);
    for (size_t i = 0; i < task.spec.successor_count; ++i) {
      auto &next = task.run.tasks[task.spec.successors[i]];
      if (--next.pending == 0)
        start(&next);
    }
  }
};
} // namespace

extern "C" uint64_t astra_run(const AstraNetwork *network,
                              const AstraTask *plan, size_t count,
                              TraceBatch sink, void *context) {
  Run run(*network, sink, context);
  // Callback arguments stay valid until the queue drains.
  run.tasks.reserve(count);
  for (size_t i = 0; i < count; ++i)
    run.tasks.push_back({run, plan[i], i, plan[i].predecessors});
  for (auto &task : run.tasks)
    if (task.pending == 0)
      run.queue->schedule_event(astra_trace::origin, Run::start, &task);
  while (!run.queue->finished())
    run.queue->proceed();
  run.trace.flush();
  return run.queue->get_current_time() - astra_trace::origin;
}
