//! Synchronous C ABI. Rust lends the entire validated plan to one native run.
//! The only callbacks deliver immutable batches of observations.
use super::{events::EventRecord, plan::ExecutionTask, Model, Network};
use std::{
    cell::RefCell,
    ffi::c_void,
    panic::{catch_unwind, AssertUnwindSafe},
    slice,
    sync::Mutex,
};

// Native Link::event_queue is shared between congestion-aware runs.
static NETWORK_QUEUE: Mutex<()> = Mutex::new(());
thread_local! {
    static AWARE_CALL: RefCell<()> = const { RefCell::new(()) };
}

#[repr(C)]
struct Dimension {
    kind: i32,
    count: i32,
    bandwidth: f64,
    latency: f64,
}
#[repr(C)]
struct Link {
    src: i32,
    dst: i32,
    bandwidth: f64,
    latency: f64,
}
#[repr(C)]
struct NetworkSpec {
    dimensions: *const Dimension,
    dimension_count: usize,
    links: *const Link,
    link_count: usize,
    fabric_devices: i32,
    aware: bool,
}
#[repr(C)]
struct TaskSpec {
    path: *const i32,
    path_len: usize,
    successors: *const usize,
    successor_count: usize,
    predecessors: usize,
    bytes: u64,
    duration_ns: u64,
    src: i32,
    dst: i32,
    dimension: usize,
}

type Sink = unsafe extern "C" fn(*mut c_void, *const EventRecord, usize);
extern "C" {
    fn astra_run(
        network: *const NetworkSpec,
        plan: *const TaskSpec,
        len: usize,
        sink: Sink,
        context: *mut c_void,
    ) -> u64;
}

// None marks the end of a successful run, while the native queue guard is held.
type BatchConsumer<'a> = &'a mut dyn FnMut(Option<&[EventRecord]>) -> Result<(), String>;
struct Receiver<'a> {
    sink: BatchConsumer<'a>,
    error: Option<String>,
}

impl Receiver<'_> {
    fn deliver(&mut self, batch: Option<&[EventRecord]>) {
        self.error = match catch_unwind(AssertUnwindSafe(|| (self.sink)(batch))) {
            Ok(result) => result.err(),
            Err(_) => Some("native trace consumer panicked".into()),
        };
    }
}

unsafe extern "C" fn consume(context: *mut c_void, records: *const EventRecord, count: usize) {
    // The caller holds an exclusive borrow for the synchronous native run.
    // The fixed-size native buffer is valid only for this callback.
    let receiver = unsafe { &mut *context.cast::<Receiver>() };
    if receiver.error.is_some() {
        return;
    }
    let batch = unsafe { slice::from_raw_parts(records, count) };
    receiver.deliver(Some(batch));
}

pub(crate) fn run(
    network: &Network,
    model: Model,
    tasks: &[ExecutionTask],
    sink: BatchConsumer,
) -> Result<u64, String> {
    let mut dimensions = vec![];
    let mut links = vec![];
    let mut fabric_devices = 0;
    match network {
        Network::Dimensions(d) => {
            dimensions.extend((0..d.topology.len()).map(|i| Dimension {
                kind: d.topology[i] as i32,
                count: d.npus_count[i] as i32,
                bandwidth: d.bandwidth[i],
                latency: d.latency[i],
            }));
        }
        Network::Fabric(f) => {
            fabric_devices = f.devices.len() as i32;
            links.extend(f.links.iter().map(|e| Link {
                src: e.src as i32,
                dst: e.dst as i32,
                bandwidth: e.bandwidth,
                latency: e.latency,
            }));
        }
    }
    let aware = model == Model::CongestionAware;
    let network = NetworkSpec {
        dimensions: dimensions.as_ptr(),
        dimension_count: dimensions.len(),
        links: links.as_ptr(),
        link_count: links.len(),
        fabric_devices,
        aware,
    };
    let plan = tasks
        .iter()
        .map(|t| TaskSpec {
            path: t.route.path.as_ptr(),
            path_len: t.route.path.len(),
            successors: t.successors.as_ptr(),
            successor_count: t.successors.len(),
            predecessors: t.predecessors,
            bytes: t.bytes,
            duration_ns: if t.bytes == 0 {
                t.route.duration_bound
            } else {
                0
            },
            src: t.route.src,
            dst: t.route.dst,
            dimension: t.route.dimension.unwrap_or(0),
        })
        .collect::<Vec<_>>();

    let mut receiver = Receiver { sink, error: None };
    let mut invoke = || {
        let span = unsafe {
            astra_run(
                &network,
                plan.as_ptr(),
                plan.len(),
                consume,
                (&mut receiver as *mut Receiver).cast(),
            )
        };
        if receiver.error.is_none() {
            receiver.deliver(None);
        }
        match receiver.error.take() {
            Some(error) => Err(error),
            None => Ok(span),
        }
    };
    if aware {
        AWARE_CALL.with(|active| {
            // A custom trace writer can call back into Rust on this thread.
            let _scope = active
                .try_borrow_mut()
                .map_err(|_| "nested congestion-aware simulation")?;
            let _guard = NETWORK_QUEUE
                .lock()
                .map_err(|_| "native queue lock poisoned")?;
            invoke()
        })
    } else {
        invoke()
    }
}
