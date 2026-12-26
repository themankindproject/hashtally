//! One timer for a connection, which the clocks of its requests share.
//!
//! A clock on a request, one timer made for it and given back when it ends,
//! is a registration with the runtime's timer and its removal, and a share of a
//! handle that every task of the runtime counts, for each request of a node
//! that answers tens of thousands in a second; it showed as a tenth of them.
//! Hyper's own clock on a head does it twice (once to start and once to be
//! reset), and a clock on a body would once more. Here a connection has one
//! timer of the runtime's, and a clock is a deadline that is kept with it:
//! making one, moving it and ending it touch nothing but the connection's own
//! lock, and the runtime's timer is set only when no deadline is near enough
//! (the first clock of a connection, and again when it has fired), so a
//! connection that makes request after request sets it once in the length of
//! a clock, not once for each request.
//!
//! A clock is late by no more than the time the timer is set for: the timer
//! is set for the nearest deadline, and when it fires each clock that is
//! waiting looks at the time again, so none is early and none is left waiting
//! for a deadline the timer was not set for.

use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use hyper::rt::{Sleep as HyperSleep, Timer};
use tokio::time::{Instant, Sleep};

/// A connection's timer, and the clocks that wait on it.
#[derive(Debug)]
pub(crate) struct Shared {
    inner: Mutex<Inner>,
    next: AtomicU64,
    /// Which thread holds the lock (see [`me`]), or 0.
    owner: AtomicU64,
    /// The runtime's timer fired while the thread that fired it held the lock:
    /// the holder wakes the clocks when it lets go.
    deferred: AtomicBool,
}

/// A number that is the current thread's and no other's, and is not 0.
fn me() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    thread_local! {
        static ME: u64 = NEXT.fetch_add(1, Relaxed);
    }
    ME.with(|me| *me)
}

#[derive(Debug)]
struct Inner {
    /// The runtime's timer. Registered with it while `armed` is set.
    sleep: Pin<Box<Sleep>>,
    /// The time `sleep` is set for, while it is registered.
    armed: Option<Instant>,
    waiters: Vec<Waiter>,
    /// What the runtime wakes when `sleep` fires. It holds the timer by a weak
    /// reference, so that the timer does not stay for what is left of its time
    /// when its connection is gone: it goes with the connection, and with it the
    /// timer of the runtime.
    wakeup: Waker,
}

#[derive(Debug)]
struct Waiter {
    id: u64,
    deadline: Instant,
    waker: Waker,
}

impl Shared {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            inner: Mutex::new(Inner {
                sleep: Box::pin(tokio::time::sleep_until(Instant::now())),
                armed: None,
                waiters: Vec::new(),
                wakeup: Waker::from(Arc::new(Wakeup(me.clone()))),
            }),
            next: AtomicU64::new(0),
            owner: AtomicU64::new(0),
            deferred: AtomicBool::new(false),
        })
    }

    fn lock(&self) -> Locked<'_> {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        self.owner.store(me(), Relaxed);
        Locked {
            shared: self,
            guard,
        }
    }

    /// A clock that ends at `deadline`.
    pub(crate) fn alarm(self: &Arc<Self>, deadline: Instant) -> Alarm {
        Alarm {
            shared: self.clone(),
            id: self.next.fetch_add(1, Relaxed),
            deadline,
        }
    }
}

/// The lock, held. The runtime's timer can fire inside a call that sets it, on
/// the thread that holds the lock (when the time it is set for has already
/// come), and what it wakes takes the lock: that would wait for itself. It sees
/// whose the lock is and leaves the wake to its holder, which does it here, as it
/// lets go.
struct Locked<'a> {
    shared: &'a Shared,
    guard: MutexGuard<'a, Inner>,
}

impl Deref for Locked<'_> {
    type Target = Inner;

    fn deref(&self) -> &Inner {
        &self.guard
    }
}

impl DerefMut for Locked<'_> {
    fn deref_mut(&mut self) -> &mut Inner {
        &mut self.guard
    }
}

impl Drop for Locked<'_> {
    fn drop(&mut self) {
        if self.shared.deferred.swap(false, Relaxed) {
            self.guard.armed = None;
            self.guard.wake_all();
        }
        self.shared.owner.store(0, Relaxed);
    }
}

impl Inner {
    /// Make sure the runtime's timer is set for the nearest deadline there is
    /// or earlier.
    fn arm(&mut self) {
        let Some(nearest) = self.waiters.iter().map(|w| w.deadline).min() else {
            return;
        };
        if self.armed.is_some_and(|at| at <= nearest) {
            return;
        }
        self.sleep.as_mut().reset(nearest);
        self.armed = Some(nearest);
        let wakeup = self.wakeup.clone();
        if self
            .sleep
            .as_mut()
            .poll(&mut Context::from_waker(&wakeup))
            .is_ready()
        {
            self.armed = None;
            self.wake_all();
        }
    }

    fn wake_all(&mut self) {
        for waiter in self.waiters.drain(..) {
            waiter.waker.wake();
        }
    }
}

/// What the runtime wakes when the timer fires: every clock that waits looks
/// at the time again, and sets the timer again if its deadline is not yet.
struct Wakeup(Weak<Shared>);

impl Wake for Wakeup {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let Some(shared) = self.0.upgrade() else {
            return;
        };
        if shared.owner.load(Relaxed) == me() {
            // This thread holds the lock, and is the one that fired the timer.
            shared.deferred.store(true, Relaxed);
        } else {
            let mut inner = shared.lock();
            inner.armed = None;
            inner.wake_all();
        }
    }
}

/// A clock: a future that is ready at its deadline. It is also hyper's sleep.
#[derive(Debug)]
pub(crate) struct Alarm {
    shared: Arc<Shared>,
    id: u64,
    deadline: Instant,
}

impl Alarm {
    /// Move the deadline.
    fn reset(&mut self, deadline: Instant) {
        self.deadline = deadline;
        if deadline <= Instant::now() {
            // Over: nothing is waited for, and nothing wakes it.
            self.leave();
        }
    }

    /// Stop waiting on the timer.
    fn leave(&self) {
        let mut inner = self.shared.lock();
        if let Some(at) = inner.waiters.iter().position(|w| w.id == self.id) {
            inner.waiters.swap_remove(at);
        }
    }
}

impl Future for Alarm {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        if Instant::now() >= this.deadline {
            this.leave();
            return Poll::Ready(());
        }
        let mut inner = this.shared.lock();
        match inner.waiters.iter_mut().find(|w| w.id == this.id) {
            Some(waiter) => {
                waiter.deadline = this.deadline;
                if !waiter.waker.will_wake(cx.waker()) {
                    waiter.waker.clone_from(cx.waker());
                }
            }
            None => inner.waiters.push(Waiter {
                id: this.id,
                deadline: this.deadline,
                waker: cx.waker().clone(),
            }),
        }
        inner.arm();
        Poll::Pending
    }
}

impl Drop for Alarm {
    fn drop(&mut self) {
        self.leave();
    }
}

impl HyperSleep for Alarm {}

/// Hyper's timer, for one connection: its clock on a head is an [`Alarm`] of
/// the connection's.
#[derive(Clone, Debug)]
pub(crate) struct ConnTimer(pub(crate) Arc<Shared>);

impl Timer for ConnTimer {
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn HyperSleep>> {
        Box::pin(self.0.alarm(Instant::now() + duration))
    }

    fn sleep_until(&self, deadline: std::time::Instant) -> Pin<Box<dyn HyperSleep>> {
        Box::pin(self.0.alarm(Instant::from_std(deadline)))
    }

    fn reset(&self, sleep: &mut Pin<Box<dyn HyperSleep>>, deadline: std::time::Instant) {
        if let Some(alarm) = sleep.as_mut().downcast_mut_pin::<Alarm>() {
            alarm.get_mut().reset(Instant::from_std(deadline));
        } else {
            *sleep = self.sleep_until(deadline);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::time::Instant as StdInstant;

    use super::*;

    const STEP: Duration = Duration::from_millis(60);

    #[tokio::test]
    async fn a_clock_is_ready_at_its_deadline_and_not_before() {
        let shared = Shared::new();
        let started = StdInstant::now();
        shared.alarm(Instant::now() + STEP).await;
        let took = started.elapsed();
        assert!(took + Duration::from_millis(5) >= STEP, "{took:?}");
        assert!(took < STEP * 10, "{took:?}");
        // One that is over is ready at once.
        shared.alarm(Instant::now()).await;
    }

    #[tokio::test]
    async fn clocks_of_one_connection_end_each_at_its_own_time_on_one_timer() {
        let shared = Shared::new();
        let started = StdInstant::now();
        let ends = |deadline: Duration| {
            let alarm = shared.alarm(Instant::now() + deadline);
            async move {
                alarm.await;
                started.elapsed()
            }
        };
        // The later is made first, so that the timer is set for it and then
        // for the earlier, which is nearer.
        let (late, early, middle) = tokio::join!(ends(STEP * 4), ends(STEP), ends(STEP * 2));
        assert!(early + Duration::from_millis(5) >= STEP, "{early:?}");
        assert!(middle + Duration::from_millis(5) >= STEP * 2, "{middle:?}");
        assert!(late + Duration::from_millis(5) >= STEP * 4, "{late:?}");
        assert!(
            early < middle && middle < late,
            "{early:?} {middle:?} {late:?}"
        );
        assert!(shared.lock().waiters.is_empty());
    }

    #[tokio::test]
    async fn a_clock_that_is_dropped_leaves_nothing_and_a_late_one_does_not_wake_early() {
        let shared = Shared::new();
        // Many clocks of a long time, made and dropped: the timer is set for
        // the first and for no other, and none stays on the list.
        for _ in 0..1000 {
            let mut alarm = pin!(shared.alarm(Instant::now() + Duration::from_secs(30)));
            let waker = Waker::noop();
            assert!(
                alarm
                    .as_mut()
                    .poll(&mut Context::from_waker(waker))
                    .is_pending()
            );
        }
        assert!(shared.lock().waiters.is_empty());
        assert!(
            shared.lock().armed.is_some(),
            "the timer is still set for the first"
        );
        // A clock nearer than that is set for, and ends on time.
        let started = StdInstant::now();
        shared.alarm(Instant::now() + STEP).await;
        assert!(started.elapsed() + Duration::from_millis(5) >= STEP);
    }

    #[tokio::test]
    async fn a_timer_goes_with_its_connection_and_does_not_wait_out_its_time() {
        let shared = Shared::new();
        let weak = Arc::downgrade(&shared);
        let mut alarm = Box::pin(shared.alarm(Instant::now() + Duration::from_secs(30)));
        assert!(
            alarm
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(shared.lock().armed.is_some());
        drop(alarm);
        drop(shared);
        assert!(
            weak.upgrade().is_none(),
            "the timer is held by the runtime's"
        );
    }

    struct Count(Arc<std::sync::atomic::AtomicUsize>);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    #[tokio::test]
    async fn a_timer_that_fires_inside_a_call_does_not_wait_for_the_lock_it_is_in() {
        let shared = Shared::new();
        let woke = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let waker = Waker::from(Arc::new(Count(woke.clone())));
        let mut alarm = pin!(shared.alarm(Instant::now() + Duration::from_secs(30)));
        assert!(
            alarm
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        {
            let inner = shared.lock();
            // The runtime's timer firing in the middle of a call that holds the
            // lock: this waited for ever, for a lock that its own thread holds.
            let wakeup = inner.wakeup.clone();
            wakeup.wake_by_ref();
            assert_eq!(
                woke.load(Relaxed),
                0,
                "the holder wakes the clocks as it lets go"
            );
        }
        assert_eq!(woke.load(Relaxed), 1);
        assert!(shared.lock().armed.is_none());
        // And when no one holds it, a thread that is not the holder takes it.
        let shared2 = shared.clone();
        std::thread::spawn(move || {
            let wakeup = shared2.lock().wakeup.clone();
            wakeup.wake_by_ref();
        })
        .join()
        .expect("a thread that wakes");
    }

    #[tokio::test]
    async fn hyper_resets_a_clock_to_now_and_it_is_over() {
        let shared = Shared::new();
        let timer = ConnTimer(shared.clone());
        let mut sleep = timer.sleep(Duration::from_secs(30));
        let waker = Waker::noop();
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(waker))
                .is_pending()
        );
        timer.reset(&mut sleep, StdInstant::now());
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(waker))
                .is_ready()
        );
        // And moved later, it waits.
        timer.reset(&mut sleep, StdInstant::now() + Duration::from_secs(30));
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(waker))
                .is_pending()
        );
    }
}
