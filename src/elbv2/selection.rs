use super::*;
use rand::Rng;
use std::{collections::BTreeMap, sync::Mutex};

// The ARN includes account and region. Counts span listeners and rules, but not
// independent load balancers or groups that happen to register the same backend.
type Target = (String, String, String, u64);
#[derive(Default)]
pub(super) struct Requests {
    state: Mutex<State>,
}
#[derive(Default)]
struct State {
    active: BTreeMap<Target, usize>,
    next: BTreeMap<(String, String), u64>,
}
pub(super) struct InFlight<'a> {
    requests: &'a Requests,
    target: Target,
}
impl Requests {
    pub fn retain_resources(&self, resources: &BTreeSet<String>) -> Result<(), Error> {
        // Completed requests retain only a per-group cursor. Deleted resource
        // cursors can be discarded while in-flight guards finish independently.
        self.state
            .lock()
            .map_err(|_| Error::internal("Target request counts are poisoned"))?
            .next
            .retain(|(lb, group), _| resources.contains(lb) && resources.contains(group));
        Ok(())
    }
    pub fn select<'a>(
        &'a self,
        lb: &str,
        group: &str,
        candidates: &[&Value],
        algorithm: &str,
        pinned: Option<usize>,
    ) -> Result<(usize, InFlight<'a>), Error> {
        let keys = candidates
            .iter()
            .map(|row| {
                (
                    lb.to_owned(),
                    group.to_owned(),
                    text(&row["Target"], "Id").to_owned(),
                    row["Target"]["Port"].as_u64().unwrap_or(0),
                )
            })
            .collect::<Vec<_>>();
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::internal("Target request counts are poisoned"))?;
        let index = if let Some(index) = pinned {
            index
        } else if algorithm == "weighted_random" {
            rand::thread_rng().gen_range(0..keys.len())
        } else {
            let choices = if algorithm == "least_outstanding_requests" {
                let least = keys
                    .iter()
                    .map(|key| state.active.get(key).copied().unwrap_or(0))
                    .min()
                    .expect("registered targets");
                keys.iter()
                    .enumerate()
                    .filter(|(_, key)| state.active.get(*key).copied().unwrap_or(0) == least)
                    .map(|(index, _)| index)
                    .collect::<Vec<_>>()
            } else {
                (0..keys.len()).collect()
            };
            let next = state
                .next
                .entry((lb.to_owned(), group.to_owned()))
                .or_default();
            let index = choices[*next as usize % choices.len()];
            *next = next.wrapping_add(1);
            index
        };
        let target = keys[index].clone();
        *state.active.entry(target.clone()).or_default() += 1;
        Ok((
            index,
            InFlight {
                requests: self,
                target,
            },
        ))
    }
}
impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        let mut state = self
            .requests
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = state.active.get_mut(&self.target) {
            *count -= 1;
            if *count == 0 {
                state.active.remove(&self.target);
            }
        }
    }
}
