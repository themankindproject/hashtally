//! Where and how urgently the threads that write run, so that the searches
//! keep their CPUs.
//!
//! Searches and writes share a node's cores, and a search must never wait
//! for a write. Two things keep the writes off the searches' CPUs:
//!
//! - **Nice values.** The threads that log, apply and merge run at a higher
//!   nice value than the search threads, so that when a CPU is wanted by
//!   both the search has it and the write takes what is left.
//! - **CPU sets** (`--write-cpus`). Nice decides only between threads that
//!   want the same CPU; a merge on the other hyperthread of a search's core
//!   still slows the search. With a set given, the write threads run only
//!   on it and every other thread of the node only off it, so that a write
//!   and a search never share a core when the set holds whole cores.
//!
//! A thread inherits both from the thread that starts it, so the threads of
//! a parallel merge run where and as low as the merge thread.
//!
//! Linux only; elsewhere the threads run where and as the system puts them.

/// The log and apply threads: light work that every write waits for.
pub(crate) const WRITE: i32 = 10;

/// The merge thread and the threads it starts: the heavy work of writing,
/// which can wait. Nice 19 is the lowest a thread can have.
pub(crate) const MERGE: i32 = 19;

/// Make the calling thread a write thread: lower it to `nice` and, when
/// `cpus` names any, keep it to them.
pub(crate) fn enter(nice: i32, cpus: &[usize]) {
    lower(nice);
    if !cpus.is_empty() {
        pin(cpus);
    }
}

/// Lower the calling thread to `nice`, unless it runs that low already,
/// and say whether it does now. Raising a nice value needs no privilege; a
/// failure leaves the thread as it was.
pub(crate) fn lower(nice: i32) -> bool {
    #[cfg(target_os = "linux")]
    {
        let me = Some(rustix::thread::gettid());
        match rustix::process::getpriority_process(me) {
            Ok(now) if now >= nice => true,
            _ => rustix::process::setpriority_process(me, nice).is_ok(),
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = nice;
        false
    }
}

/// Keep the calling thread, and the threads it starts from now on, to
/// `cpus`, and say whether it took.
pub(crate) fn pin(cpus: &[usize]) -> bool {
    #[cfg(target_os = "linux")]
    {
        let mut set = rustix::thread::CpuSet::new();
        for &cpu in cpus {
            set.set(cpu);
        }
        rustix::thread::sched_setaffinity(None, &set).is_ok()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = cpus;
        false
    }
}

/// The CPUs the calling thread may run on, in order.
fn allowed() -> Result<Vec<usize>, String> {
    #[cfg(target_os = "linux")]
    {
        let set = rustix::thread::sched_getaffinity(None).map_err(|e| format!("the CPUs: {e}"))?;
        Ok((0..rustix::thread::CpuSet::MAX_CPU)
            .filter(|&cpu| set.is_set(cpu))
            .collect())
    }
    #[cfg(not(target_os = "linux"))]
    {
        Err("--write-cpus works on Linux only".into())
    }
}

/// Keep the calling thread, and every thread it starts from now on, off
/// `writes`: the CPUs the write threads keep to. Nothing for none.
///
/// # Errors
///
/// `writes` names a CPU this thread may not run on, or every one it may.
pub(crate) fn keep_off(writes: &[usize]) -> Result<(), String> {
    if writes.is_empty() {
        return Ok(());
    }
    let allowed = allowed()?;
    if let Some(cpu) = writes.iter().find(|cpu| !allowed.contains(cpu)) {
        return Err(format!(
            "--write-cpus: this process may not run on CPU {cpu}; it may on {}",
            list(&allowed)
        ));
    }
    let rest: Vec<usize> = allowed
        .into_iter()
        .filter(|cpu| !writes.contains(cpu))
        .collect();
    if rest.is_empty() {
        return Err("--write-cpus leaves no CPU to the searches".into());
    }
    if pin(&rest) {
        Ok(())
    } else {
        Err(format!(
            "--write-cpus: could not keep to CPUs {}",
            list(&rest)
        ))
    }
}

/// A list of CPUs as `taskset -c` takes it: numbers and ranges, separated
/// by commas, such as `3,7` or `6-7`. Sorted, each once.
///
/// # Errors
///
/// Anything else, or a CPU past the most the system can number.
pub(crate) fn parse_cpus(text: &str) -> Result<Vec<usize>, String> {
    const MAX: usize = 1024;
    let bad = || format!("{text:?} is not a list of CPUs such as 3,7 or 6-7");
    let mut cpus = Vec::new();
    for item in text.split(',').map(str::trim) {
        let (first, last) = item.split_once('-').unwrap_or((item, item));
        let first: usize = first.trim().parse().map_err(|_| bad())?;
        let last: usize = last.trim().parse().map_err(|_| bad())?;
        if first > last || last >= MAX {
            return Err(bad());
        }
        cpus.extend(first..=last);
    }
    cpus.sort_unstable();
    cpus.dedup();
    Ok(cpus)
}

/// `cpus` as `parse_cpus` reads them, ranges joined.
fn list(cpus: &[usize]) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let mut rest = cpus;
    while let Some(&first) = rest.first() {
        let run = rest
            .iter()
            .zip(first..)
            .take_while(|(cpu, want)| **cpu == *want)
            .count();
        let last = rest[run - 1];
        let comma = if out.is_empty() { "" } else { "," };
        let _ = if run > 1 {
            write!(out, "{comma}{first}-{last}")
        } else {
            write!(out, "{comma}{first}")
        };
        rest = &rest[run..];
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_of_cpus_reads_as_taskset_writes_it() {
        assert_eq!(parse_cpus("3,7"), Ok(vec![3, 7]));
        assert_eq!(parse_cpus(" 6-7 , 2,3-3,6"), Ok(vec![2, 3, 6, 7]));
        for bad in ["", "a", "3-", "-3", "7-6", "1,,2", "1024"] {
            assert!(parse_cpus(bad).is_err(), "{bad:?}");
        }
        assert_eq!(list(&[0, 1, 2, 5, 7, 8]), "0-2,5,7-8");
        assert_eq!(list(&[]), "");
    }

    #[cfg(target_os = "linux")]
    fn nice() -> i32 {
        rustix::process::getpriority_process(Some(rustix::thread::gettid())).expect("a nice value")
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_lowered_thread_and_the_threads_it_starts_run_at_its_nice_value() {
        let mine = nice();
        let (lowered, child, again) = std::thread::spawn(|| {
            assert!(lower(WRITE));
            let lowered = nice();
            let child = std::thread::spawn(nice).join().expect("the child");
            // Lowering it to less than it runs at leaves it as it is.
            assert!(lower(WRITE - 1));
            (lowered, child, nice())
        })
        .join()
        .expect("the thread");
        assert_eq!(lowered, WRITE.max(mine));
        assert_eq!(child, lowered, "a thread it starts inherits it");
        assert_eq!(again, lowered);
        assert_eq!(nice(), mine, "the other threads keep theirs");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_thread_kept_off_the_write_cpus_and_its_threads_stay_off_them() {
        let mine = allowed().expect("the CPUs");
        let (writes, rest, child) = std::thread::spawn(move || {
            let writes = vec![*mine.last().expect("a CPU")];
            if mine.len() == 1 {
                assert!(keep_off(&writes).is_err(), "no CPU is left");
                return (writes, mine, Vec::new());
            }
            keep_off(&writes).expect("kept off");
            let child = std::thread::spawn(|| allowed().expect("the CPUs"))
                .join()
                .expect("the child");
            (writes, allowed().expect("the CPUs"), child)
        })
        .join()
        .expect("the thread");
        if !child.is_empty() {
            assert!(!rest.contains(&writes[0]));
            assert_eq!(child, rest, "a thread it starts inherits it");
        }
        assert!(
            keep_off(&[usize::MAX - 1]).is_err(),
            "a CPU it may not run on"
        );
    }
}
