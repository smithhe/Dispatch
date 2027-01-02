//! Per-host admission and ownership. The adapter stores one slot per live token
//! and serializes these transitions with its FIFO queue under the host lock.

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HostSlots {
    // None until the first DB read or an authoritative update.
    limit: Option<Option<usize>>,
    pub(crate) active: usize,
}

impl HostSlots {
    pub fn active(self) -> usize {
        self.active
    }

    pub fn hydrate(&mut self, limit: Option<u32>) {
        if self.limit.is_none() {
            self.update_limit(limit);
        }
    }

    /// Shrinking never revokes existing permits. Block admissions until they drain.
    pub fn update_limit(&mut self, limit: Option<u32>) {
        self.limit = Some(limit.map(|n| n.max(1) as usize));
    }

    /// The owner is the value at this slot in the adapter's live table.
    pub fn reserve(&mut self, owner: &mut Option<u64>, token: u64, queued_ahead: bool) -> bool {
        if self.limit.is_none()
            || queued_ahead
            || owner.is_some()
            || self.limit.flatten().is_some_and(|n| self.active >= n)
        {
            return false;
        }
        let Some(next) = self.active.checked_add(1) else {
            return false;
        };
        self.active = next;
        *owner = Some(token);
        true
    }

    pub fn release(&mut self, owner: &mut Option<u64>, token: u64) -> bool {
        if *owner != Some(token) {
            return false;
        }
        let Some(next) = self.active.checked_sub(1) else {
            return false;
        };
        self.active = next;
        *owner = None;
        true
    }
}
