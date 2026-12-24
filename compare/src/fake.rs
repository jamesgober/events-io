//! A fake system with a known delay and a known stall, to prove the
//! generator (RULES.md section 4): every reply takes `delay`, and a call
//! that begins inside the stall `[stall_at, stall_at + stall_for)` is held
//! until the stall ends, then takes `delay`.

use crate::{
    adapter::{Error, Event, Sender, System},
    clock::{Clock, Nanos},
};

#[derive(Debug, Clone, Copy)]
pub struct Fake {
    pub delay: Nanos,
    pub stall_at: Nanos,
    pub stall_for: Nanos,
}

impl Fake {
    /// When a call that begins at `start` is answered.
    pub fn answered(&self, start: Nanos) -> Nanos {
        let end = self.stall_at + self.stall_for;
        let from = if (self.stall_at..end).contains(&start) {
            end
        } else {
            start
        };
        from + self.delay
    }
}

impl System for Fake {
    fn name(&self) -> String {
        "fake".into()
    }

    fn sender(&self) -> Result<Box<dyn Sender>, Error> {
        Ok(Box::new(*self))
    }
}

impl Sender for Fake {
    fn publish(&mut self, _event: &Event<'_>, clock: &dyn Clock) -> Result<(), Error> {
        clock.sleep_until(self.answered(clock.now()));
        Ok(())
    }
}
