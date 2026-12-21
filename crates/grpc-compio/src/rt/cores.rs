//! Cores for per-core servers: a thread with its own runtime on compio,
//! a core of the calling simulated process under compio-sim, which runs no
//! OS threads. This is the one place that tells them apart.

use std::future::Future;
use std::io;
use std::thread;

use crate::transport::Error;

/// Fails unless `cores` cores can start. Under compio-sim the cores are the
/// calling task's simulated process's, so it must have at least `cores` of
/// them; compio starts threads, so any number can.
pub(crate) fn check_cores(cores: usize) -> Result<(), Error> {
    #[cfg(compio_sim)]
    {
        let have = compio_sim::process::current().map(|process| process.cores());
        if have.is_none_or(|have| have < cores) {
            let here = match have {
                Some(have) => format!("its process has {have}"),
                None => "the caller is in no simulated process".to_owned(),
            };
            return Err(Error::Config(format!(
                "{cores} per-core servers under compio-sim run on the calling process's cores, \
                 and {here}: give it {cores} with compio_sim::process::Builder::cores"
            )));
        }
    }
    #[cfg(not(compio_sim))]
    let _ = cores;
    Ok(())
}

/// Starts core `index`, which runs the future `start` makes: on a new
/// thread named `name` with its own runtime (returned), or under compio-sim
/// on core `index` of the calling task's simulated process (see
/// [`check_cores`]; nothing returned). On a thread, `prepare` runs first,
/// before the runtime exists (to pin the thread to a CPU, so the runtime's
/// kernel workers inherit it), and `start` gets its result; a simulated
/// core has no thread to prepare, and `start` gets `Ok`.
pub(crate) fn spawn_core<P, S, Fut>(
    index: usize,
    name: String,
    prepare: P,
    start: S,
) -> Result<Option<thread::JoinHandle<()>>, Error>
where
    P: FnOnce() -> io::Result<()> + Send + 'static,
    S: FnOnce(io::Result<()>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + 'static,
{
    #[cfg(compio_sim)]
    {
        let _ = (name, prepare);
        // Dropped unstarted, `start`'s captures go with it.
        compio_sim::process::try_spawn_on_core(index, async move { start(Ok(())).await })
            .map_err(|error| Error::Config(format!("core {index} can't start: {error}")))?
            .detach();
        Ok(None)
    }
    #[cfg(not(compio_sim))]
    {
        let _ = index;
        thread::Builder::new()
            .name(name)
            .spawn(move || {
                let prepared = prepare();
                super::block_on(start(prepared))
            })
            .map(Some)
            .map_err(Error::Io)
    }
}
