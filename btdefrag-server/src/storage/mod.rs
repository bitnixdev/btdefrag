pub(crate) mod capacity;
pub mod deduplication;
pub mod file_store;
pub mod layout;
pub mod output;
pub(crate) mod resolve;
pub mod scan;
pub(crate) mod verification;

fn transient_read(kind: std::io::ErrorKind) -> bool {
    use std::io::ErrorKind;
    matches!(
        kind,
        ErrorKind::NotFound
            | ErrorKind::Interrupted
            | ErrorKind::WouldBlock
            | ErrorKind::TimedOut
            | ErrorKind::ResourceBusy
            | ErrorKind::StaleNetworkFileHandle
    )
}
