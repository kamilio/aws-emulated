use super::*;

impl Runtimes {
    /// Expire and bound idle on-demand runtimes without interrupting active calls.
    pub async fn prune_idle(self: &Arc<Self>) {
        self.pollers.lock().expect("poller credentials").retain(|_, (used, _)| used.elapsed() < Duration::from_secs(300));
        let mut retired = Vec::new();
        {
            let mut functions = self.functions.lock().await;
            let mut idle = functions
                .iter()
                .flat_map(|(key, slots)| {
                    slots.iter().filter_map(|slot| {
                        let guard = slot.clone().try_lock_owned().ok()?;
                        guard.as_ref()?;
                        Some((key.clone(), guard))
                    })
                })
                .collect::<Vec<_>>();
            idle.sort_unstable_by_key(|(_, slot)| {
                std::cmp::Reverse(slot.as_ref().expect("idle runtime").last_used)
            });
            let per_function =
                std::thread::available_parallelism().map_or(4, |cpus| cpus.get().max(4));
            let mut counts = BTreeMap::<String, usize>::new();
            let mut total = 0;
            for (key, mut slot) in idle {
                let function = key.rsplit_once(':').expect("versioned runtime key").0;
                let count = counts.entry(function.to_owned()).or_default();
                if total >= 128
                    || *count >= per_function
                    || slot.as_ref().expect("idle runtime").last_used.elapsed()
                        >= Duration::from_secs(300)
                {
                    retired.push(slot.take().expect("idle runtime"));
                } else {
                    total += 1;
                    *count += 1;
                }
            }
            // Remove empty slots as well as their map entries. Locked slots are
            // active invocations and do not count toward the idle limits.
            functions.retain(|_, slots| {
                slots.retain(|slot| slot.try_lock().map_or(true, |guard| guard.is_some()));
                !slots.is_empty()
            });
        }
        let mut stopping = tokio::task::JoinSet::new();
        for runtime in retired {
            if stopping.len() >= 8 {
                stopping.join_next().await;
            }
            let runtimes = self.clone();
            stopping.spawn(async move { runtimes.stop(runtime).await });
        }
        while stopping.join_next().await.is_some() {}
    }
}
