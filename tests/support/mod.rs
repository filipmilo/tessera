use std::{
    fs::{File, TryLockError},
    path::Path,
};

pub fn worker_has_exited(lock_path: &Path) -> bool {
    if lock_path.with_extension("sock").try_exists().unwrap() {
        return false;
    }

    let lock = File::options().write(true).open(lock_path).unwrap();
    match lock.try_lock() {
        Ok(()) => true,
        Err(TryLockError::WouldBlock) => false,
        Err(TryLockError::Error(error)) => panic!("cannot lock {}: {error}", lock_path.display()),
    }
}
