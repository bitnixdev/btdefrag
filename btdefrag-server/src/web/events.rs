use tokio::sync::broadcast;

#[derive(Clone, Debug)]
pub enum StateEvent {
    DataChanged,
    ScanProgress,
}

pub type EventTx = broadcast::Sender<StateEvent>;
