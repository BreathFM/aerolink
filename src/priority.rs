//! Scheduling priority of the node's threads.
//!
//! Every 20 ms each guild needs its next packet, and the pacers wake up to hand out the next page. When other programs
//! keep the CPUs busy, a normal thread can wait several milliseconds to run after its timer fired; those waits add up
//! to audible stutter in Discord although there is CPU time left overall. A higher priority lets the audio threads run
//! as soon as they wake up. They only need a fraction of a core, so the other programs barely notice.
//!
//! On Linux the policy and the nice value belong to the thread and are inherited by every thread it starts. Applied in
//! `main` before the async runtime starts, they therefore cover all threads of the node: the runtime's workers, the
//! converter and variant threads and Songbird's mixers, which send the packets to Discord.

use std::{fmt, str::FromStr};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AudioPriority {
    /// Leave the scheduling as it is.
    Normal,
    /// Nice -10. Helps against other processes in the same container or cgroup only.
    High,
    /// Real-time round robin at a low real-time priority; falls back to `High`. Runs before all normal processes,
    /// across containers too. The kernel keeps 5 % of each second for normal processes, so a fault cannot lock up the
    /// machine.
    Realtime,
}

impl FromStr for AudioPriority {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, ()> {
        match s.trim().to_ascii_lowercase().as_str() {
            "normal" => Ok(Self::Normal),
            "high" => Ok(Self::High),
            "realtime" => Ok(Self::Realtime),
            _ => Err(()),
        }
    }
}

impl fmt::Display for AudioPriority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Normal => "normal",
            Self::High => "high",
            Self::Realtime => "realtime",
        })
    }
}

/// Real-time priority used for `Realtime` (1-99). Low on purpose: above every normal process, below the kernel's own
/// real-time threads.
#[cfg(target_os = "linux")]
const RT_PRIORITY: libc::c_int = 10;
#[cfg(target_os = "linux")]
const HIGH_NICE: libc::c_int = -10;

/// Applies `priority` to the calling thread and so to every thread started after it. Returns what was reached.
#[cfg(target_os = "linux")]
pub fn apply(priority: AudioPriority) -> Result<AudioPriority, String> {
    if priority == AudioPriority::Realtime {
        let param = libc::sched_param { sched_priority: RT_PRIORITY };
        // SAFETY: plain syscall on the calling thread with a valid parameter struct
        if unsafe { libc::sched_setscheduler(0, libc::SCHED_RR, &param) } == 0 {
            return Ok(AudioPriority::Realtime);
        }
        let rt_error = std::io::Error::last_os_error();
        return match apply(AudioPriority::High) {
            Ok(reached) => Err(format!("real-time scheduling not allowed ({rt_error}), using {reached} instead")),
            Err(e) => Err(format!("real-time scheduling not allowed ({rt_error}); {e}")),
        };
    }
    if priority == AudioPriority::High {
        // SAFETY: plain syscall; `0` is the calling thread
        if unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, HIGH_NICE) } == 0 {
            return Ok(AudioPriority::High);
        }
        return Err(format!("raising the priority not allowed ({})", std::io::Error::last_os_error()));
    }
    Ok(AudioPriority::Normal)
}

#[cfg(not(target_os = "linux"))]
pub fn apply(priority: AudioPriority) -> Result<AudioPriority, String> {
    match priority {
        AudioPriority::Normal => Ok(AudioPriority::Normal),
        _ => Err("only supported on Linux".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_setting() {
        assert_eq!("realtime".parse(), Ok(AudioPriority::Realtime));
        assert_eq!(" High ".parse(), Ok(AudioPriority::High));
        assert_eq!("normal".parse(), Ok(AudioPriority::Normal));
        assert!("fast".parse::<AudioPriority>().is_err());
    }

    #[test]
    fn normal_changes_nothing() {
        assert_eq!(apply(AudioPriority::Normal), Ok(AudioPriority::Normal));
    }
}
