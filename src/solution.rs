use std::collections::VecDeque;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{Counters, TaskRecord};
use crate::client::workload::{NUM_WORKERS, Task};
use crate::engine::Pool;


#[derive(Default)]
pub(crate) struct Solution {
    q: VecDeque<WaitingTask>,
}

impl Policy for Solution {
    fn push(&mut self, j: WaitingTask) {
        self.q.push_back(j); // new jobs go to the back of the line
    }

    // Senior dev note:
    // I changed the logic of the pop function to be more accurate to the cilent's wishes.
    // Before, if a job did not fit, then the function would return none without considering a waiting job that could fit.
    // Now, if the job at front doesn't fit, it considers other jobs that are waiting that may fit.
    // I also condensed the logic into two lines. 
    // First line gets the index of a fitting job.
    // Second line uses that index to remove it from the queue. 
    
    fn pop(&mut self, free: Capacity, _now: Duration) -> Option<WaitingTask> {
    let index = self.q.iter().position(|job| free.fits(job))?;
    self.q.remove(index)
    }

    fn len(&self) -> usize {
        self.q.len()
    }
}

impl Solution {
 
    // Senior dev note: the cilent wants us to reserve budget from dispatch until a job finishes.
    // I modified the on_dispatch and on_start functions to reflect this. 
    pub(crate) fn on_dispatch(c: &mut Counters, t: &Task) {
        c.workers_reserved += 1;
        c.dispatched += 1;

        c.cpu_reserved += t.cpu_cost;
        if c.cpu_reserved > c.peak_cpu {
            c.peak_cpu = c.cpu_reserved;
        }

        if c.workers_reserved > c.peak_workers {
            c.peak_workers = c.workers_reserved;
        }
    }


    pub(crate) fn on_start(c: &mut Counters, _t: &Task) {
        c.started += 1;
    }


    pub(crate) fn free_cap(c: &Counters) -> Capacity {
        Capacity {
            slots: NUM_WORKERS - c.workers_reserved,
            budget: 100 - c.cpu_reserved.min(100),
        }
    }

    /* 
    // Senior dev note:
    Just because every job that has arrived so far has been completed,
    doesn't mean work is done. The producer may still be submitting jobs to the waiting queue (z == false). 
    Thus, the correct condition is e && z, since if there's nothing in the waiting queue (e) and the producer is no longer submitting jobs to the waiting queue,
    then we can safely stop dispatching jobs. The key phrase is "stop dispatching jobs", it doesn't mean 
    jobs have finished their work, just that no more need to be dispatched by the task manager.
     */ 
    pub(crate) fn should_stop(_c: &Counters, e: bool, z: bool) -> bool {
       // let _d = c.completed > 0 && c.completed == c.arrived; this isn't necessary, see above.
        e && z 
    }

    // every worker grabs the next job and runs it. while let is shorter than a loop
    // and the lock is only held for like a nanosecond while it grabs the job

    // Senior dev note: The lock was incorrectly held by a worker after accessing the receiver channel instead of being released.
    // This effectively made it so only one worker thread ran at a time instead of concurrent exxecution.
    // I modified the function to fix this: now a worker thread will release the lock after accessing the receiver channel.
    pub(crate) fn run_worker(
        w: usize,
        rx: Arc<Mutex<mpsc::Receiver<WaitingTask>>>,
        p: Arc<Pool>,
    ) -> Vec<TaskRecord> {
        let mut v = Vec::new();
        while let Ok(x) = { 
            let receiver = rx.lock().unwrap();
            receiver.recv()
        }
        // loop begins here 
        {
            let t = x.task;
            let a = p.start_task(w, &t);
            t.run();
            let b = p.finish_task(w, &t);
            v.push(TaskRecord {
                id: t.id,
                kind: t.kind,
                worker_id: w,
                cpu_cost: t.cpu_cost,
                requested_duration_ms: t.duration_ms,
                arrival: x.arrived_at,
                start: a - p.origin(),
                finish: b - p.origin(),
            });
        }
        v
    }
}
