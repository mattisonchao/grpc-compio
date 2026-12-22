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
/// [`check_cores`]; nothing returned). A thread is pinned to `cpu`, when
/// there is one, as its runtime is built (`block_on_pinned`), and `start`
/// gets whether the pin took; a simulated core is never pinned, and `start`
/// gets `Ok`.
pub(crate) fn spawn_core<S, Fut>(
    index: usize,
    name: String,
    cpu: Option<usize>,
    start: S,
) -> Result<Option<thread::JoinHandle<()>>, Error>
where
    S: FnOnce(io::Result<()>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + 'static,
{
    #[cfg(compio_sim)]
    {
        let _ = (name, cpu);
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
            .spawn(move || super::block_on_pinned(cpu, start))
            .map(Some)
            .map_err(Error::Io)
    }
}
