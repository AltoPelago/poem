use std::{
    collections::VecDeque,
    future::Future,
    sync::{Arc, Mutex},
};

use tokio::sync::Notify;

struct State {
    waiting: VecDeque<String>,
    active: bool,
    paused: bool,
    closed: bool,
}

pub(crate) struct Queue {
    state: Mutex<State>,
    changed: Notify,
    capacity: usize,
}

#[derive(PartialEq, Eq)]
pub(crate) enum Admission {
    Accepted,
    Full,
    Closed,
}

struct ActiveJob(Arc<Queue>);

impl Drop for ActiveJob {
    fn drop(&mut self) {
        self.0.state.lock().expect("queue lock").active = false;
    }
}

impl Queue {
    pub(crate) fn new(capacity: usize, paused: bool) -> Self {
        Self {
            state: Mutex::new(State {
                waiting: VecDeque::new(),
                active: false,
                paused,
                closed: false,
            }),
            changed: Notify::new(),
            capacity,
        }
    }

    pub(crate) fn admit(&self, message: String) -> bool {
        self.admission(message) == Admission::Accepted
    }

    pub(crate) fn admission(&self, message: String) -> Admission {
        let mut state = self.state.lock().expect("queue lock");
        if state.closed {
            return Admission::Closed;
        }
        if state.waiting.len() + usize::from(state.active) >= self.capacity {
            return Admission::Full;
        }
        state.waiting.push_back(message);
        self.changed.notify_one();
        Admission::Accepted
    }

    pub(crate) fn pause(&self, paused: bool) {
        self.state.lock().expect("queue lock").paused = paused;
        self.changed.notify_one();
    }

    pub(crate) fn close(&self) {
        let mut state = self.state.lock().expect("queue lock");
        state.closed = true;
        state.waiting.clear();
        self.changed.notify_one();
    }

    pub(crate) fn run<F, Fut>(self: Arc<Self>, consume: F)
    where
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let consume = Arc::new(consume);
        tokio::spawn(async move {
            loop {
                let job = {
                    let mut state = self.state.lock().expect("queue lock");
                    if state.closed {
                        return;
                    }
                    let job = if state.paused {
                        None
                    } else {
                        state.waiting.pop_front()
                    };
                    if job.is_some() {
                        state.active = true;
                    }
                    job
                };
                if let Some(job) = job {
                    let consume = consume.clone();
                    let active = ActiveJob(self.clone());
                    // Keep the queue running if application work panics.
                    let _ = tokio::spawn(async move {
                        let _active = active;
                        consume(job).await
                    })
                    .await;
                } else {
                    self.changed.notified().await;
                }
            }
        });
    }
}
