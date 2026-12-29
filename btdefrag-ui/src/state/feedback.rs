use std::time::Duration;

use rune::Tx;
use rune_kit_core::headless::{ToastEvent, ToastStack};

use super::{ToastNotice, UiState};

/// One region shared by copy feedback, actions and refresh errors. Reusing the
/// same key replaces the message and its timer together.
#[derive(Default)]
pub(super) struct Feedback {
    stack: ToastStack<ToastNotice>,
    hovered: bool,
    focused: bool,
}

impl Feedback {
    fn replace(&mut self, notice: ToastNotice, now: f64) {
        let _ = self.stack.step(ToastEvent::Shown {
            key: "btdefrag-toast".into(),
            secs: notice.is_ok().then_some(4.),
            options: notice,
            now,
        });
    }

    pub(super) fn error(&mut self, message: impl Into<String>) {
        // Synchronous validation failures have no timer or clock dependency.
        self.replace(ToastNotice::new(false, message), 0.);
    }

    pub(super) fn show(&mut self, notice: ToastNotice, tx: &mut Tx) {
        self.replace(notice, tx.clock());
        self.schedule(tx);
    }

    fn schedule(&self, tx: &mut Tx) {
        if let Some(due) = self.stack.next_due() {
            tx.wake_after(Duration::from_secs_f64((due - tx.clock()).max(0.)));
        }
    }

    fn hold(&mut self, tx: &mut Tx) {
        let now = tx.clock();
        let _ = self.stack.step(if self.hovered || self.focused {
            ToastEvent::PointerOver { now }
        } else {
            ToastEvent::PointerLeft { now }
        });
        self.schedule(tx);
    }

    pub(super) fn poll(&mut self, now: f64, tx: &mut Tx) -> bool {
        let Some(due) = self.stack.next_due() else {
            return false;
        };
        if now < due {
            self.schedule(tx);
            return false;
        }
        let _ = self.stack.step(ToastEvent::Tick { now });
        self.stack.front().is_none()
    }
}

impl UiState {
    pub fn toast(&self) -> Option<&ToastNotice> {
        self.view.feedback.stack.front().map(|entry| &entry.options)
    }

    pub(crate) fn copied(&mut self, name: &str, ok: bool, tx: &mut Tx) {
        let message = if ok {
            format!("Copied {name}")
        } else {
            format!("Could not copy {name}")
        };
        self.view.feedback.show(ToastNotice::new(ok, message), tx);
    }

    pub fn dismiss_toast(&mut self) {
        self.view.feedback = Feedback::default();
    }

    pub(crate) fn hover_toast(&mut self, hovered: bool, tx: &mut Tx) {
        self.view.feedback.hovered = hovered;
        self.view.feedback.hold(tx);
    }

    pub(crate) fn focus_toast(&mut self, focused: bool, tx: &mut Tx) {
        self.view.feedback.focused = focused;
        self.view.feedback.hold(tx);
    }
}
