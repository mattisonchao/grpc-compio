//! The names of a set's slots and of their threads.

use crate::transport::Error;

/// How much of a thread's name Linux keeps, in bytes.
const THREAD_NAME: usize = 15;

/// Fails for a name no thread can have.
pub(super) fn check(name: &str) -> Result<(), Error> {
    if name.is_empty() {
        return Err(Error::Config(
            "the slots' name is empty: name what they run, such as \"api\"".to_owned(),
        ));
    }
    if name.contains('\0') {
        return Err(Error::Config(format!(
            "the slots' name {name:?} has a NUL byte, which a thread's name can't have"
        )));
    }
    Ok(())
}

/// Slot `index`'s name, in full: `api-2`.
pub(super) fn slot(name: &str, index: usize) -> String {
    format!("{name}-{index}")
}

/// The name of slot `index`'s thread: `api-2`, with `name` cut short where
/// Linux would cut off the number.
pub(super) fn thread(name: &str, index: usize) -> String {
    let number = format!("-{index}");
    let room = THREAD_NAME.saturating_sub(number.len());
    let kept = name.floor_char_boundary(room);
    format!("{}{number}", &name[..kept])
}

#[cfg(test)]
mod tests;
