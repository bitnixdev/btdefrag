use tokio::sync::broadcast;

#[derive(Clone, Debug)]
pub enum StateEvent {
    DataChanged,
}

pub type EventTx = broadcast::Sender<StateEvent>;
