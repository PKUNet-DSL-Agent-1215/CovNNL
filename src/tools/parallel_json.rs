//! Encode batches in parallel and commit them in submission order.
use std::{
    sync::mpsc::{self, Receiver, SyncSender, TryRecvError},
    thread::{self, Scope},
};

pub(crate) const WORKERS: usize = 32;

type Encode<'a> = Box<dyn FnOnce(&mut Vec<u8>) -> Result<(), String> + Send + 'a>;
type Commit<'a> = &'a mut dyn FnMut(&[u8]) -> Result<(), String>;

struct Job<'a> {
    encode: Encode<'a>,
    buffer: Vec<u8>,
}
struct Worker<'a> {
    input: SyncSender<Job<'a>>,
    output: Receiver<Result<Vec<u8>, String>>,
    buffer: Vec<u8>,
}

pub(crate) struct Encoder<'scope, 'env> {
    scope: &'scope Scope<'scope, 'env>,
    workers: [Option<Worker<'env>>; WORKERS],
    head: usize,
    pending: usize,
}

impl<'scope, 'env> Encoder<'scope, 'env> {
    pub fn new(scope: &'scope Scope<'scope, 'env>) -> Self {
        Self {
            scope,
            workers: std::array::from_fn(|_| None),
            head: 0,
            pending: 0,
        }
    }

    pub fn submit(
        &mut self,
        encode: impl FnOnce(&mut Vec<u8>) -> Result<(), String> + Send + 'env,
        commit: Commit<'_>,
    ) -> Result<(), String> {
        if self.pending == WORKERS {
            self.commit_next(true, commit)?;
        }
        // Reuse a worker only after its previous block has been written.
        let slot = (self.head + self.pending) % WORKERS;
        if self.workers[slot].is_none() {
            self.workers[slot] = Some(spawn(self.scope, slot)?);
        }
        let worker = self.workers[slot].as_mut().unwrap();
        worker
            .input
            .send(Job {
                encode: Box::new(encode),
                buffer: std::mem::take(&mut worker.buffer),
            })
            .map_err(|_| "JSON encoder stopped".to_owned())?;
        self.pending += 1;
        while self.pending > 0 && self.commit_next(false, commit)? {}
        Ok(())
    }

    pub fn finish(&mut self, commit: Commit<'_>) -> Result<(), String> {
        while self.pending > 0 {
            self.commit_next(true, commit)?;
        }
        Ok(())
    }

    fn commit_next(&mut self, wait: bool, commit: Commit<'_>) -> Result<bool, String> {
        let worker = self.workers[self.head].as_mut().unwrap();
        let mut buffer = if wait {
            worker.output.recv().map_err(|_| "JSON encoder stopped")??
        } else {
            match worker.output.try_recv() {
                Ok(result) => result?,
                Err(TryRecvError::Empty) => return Ok(false),
                Err(TryRecvError::Disconnected) => return Err("JSON encoder stopped".into()),
            }
        };
        commit(&buffer)?;
        buffer.clear();
        worker.buffer = buffer;
        self.head = (self.head + 1) % WORKERS;
        self.pending -= 1;
        Ok(true)
    }
}

fn spawn<'scope, 'env>(
    scope: &'scope Scope<'scope, 'env>,
    slot: usize,
) -> Result<Worker<'env>, String> {
    let (input, jobs) = mpsc::sync_channel::<Job<'env>>(1);
    let (completed, output) = mpsc::sync_channel(1);
    thread::Builder::new()
        .name(format!("covnnl-json-{slot}"))
        .spawn_scoped(scope, move || {
            while let Ok(Job { encode, mut buffer }) = jobs.recv() {
                let result = encode(&mut buffer).map(|()| buffer);
                if completed.send(result).is_err() {
                    break;
                }
            }
        })
        .map_err(|error| format!("start JSON worker: {error}"))?;
    Ok(Worker {
        input,
        output,
        buffer: Vec::new(),
    })
}
