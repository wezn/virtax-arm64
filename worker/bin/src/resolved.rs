use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// How often every name is resolved again.
pub const EVERY: Duration = Duration::from_secs(30);
/// How long one name's resolving may take before it counts as failed.
pub const AT_MOST: Duration = Duration::from_secs(5);

/// The IPv4 addresses of the nodes whose address is a host name, as last
/// resolved: resolving happens aside, never while the routes are made, and a
/// name whose resolving fails keeps the addresses it had.
#[derive(Default)]
pub struct Resolved {
    known: Mutex<BTreeMap<String, Vec<Ipv4Addr>>>,
    wanted: Mutex<BTreeSet<String>>,
    renewed: Mutex<BTreeSet<String>>,
    asked: tokio::sync::Notify,
}

/// A node's address as the configuration or the state gives it.
pub enum At<'a> {
    Address(IpAddr),
    Name(&'a str),
}

impl<'a> At<'a> {
    pub fn of(at: &'a str) -> Self {
        match at.parse() {
            Ok(address) => Self::Address(address),
            Err(_) => Self::Name(at),
        }
    }
}

impl Resolved {
    /// The addresses last known for `names`, which become the names
    /// resolved from now on; a name not asked for before is resolved at once,
    /// and has none until then.
    pub fn addresses<'a>(&self, names: impl IntoIterator<Item = &'a str>) -> Vec<Ipv4Addr> {
        let names: BTreeSet<String> = names.into_iter().map(str::to_owned).collect();
        let fresh: Vec<String> = {
            let mut wanted = lock(&self.wanted);
            let fresh = names.difference(&wanted).cloned().collect();
            wanted.clone_from(&names);
            fresh
        };
        if !fresh.is_empty() {
            lock(&self.renewed).extend(fresh);
            self.asked.notify_one();
        }
        let mut known = lock(&self.known);
        known.retain(|name, _| names.contains(name));
        names
            .iter()
            .filter_map(|name| known.get(name))
            .flatten()
            .copied()
            .collect()
    }

    /// The address `name` last resolved to, when it has: the first of them,
    /// as a node is reached at one. It asks for nothing and changes nothing
    /// of what is resolved ([`Resolved::addresses`] says which names are).
    pub fn known(&self, name: &str) -> Option<Ipv4Addr> {
        lock(&self.known)
            .get(name)
            .and_then(|addresses| addresses.first().copied())
    }

    /// For tests: as if `name` had last resolved to `addresses`.
    #[cfg(test)]
    pub fn knowing(name: &str, addresses: &[Ipv4Addr]) -> Self {
        let resolved = Self::default();
        lock(&resolved.wanted).insert(name.to_owned());
        lock(&resolved.known).insert(name.to_owned(), addresses.to_vec());
        resolved
    }

    /// Resolves every name asked for with `resolve`, each on its own and
    /// side by side, each given at most `at_most`: a name at once when it is
    /// new, and every name again every `every`; a name that gave no addresses
    /// waits for the next round like the others. A name is asked once at a
    /// time. Calls `changed` whenever a name's addresses change. A failed,
    /// empty or late answer changes nothing.
    pub async fn keep<R, F>(
        self: Arc<Self>,
        resolve: R,
        every: Duration,
        at_most: Duration,
        changed: impl Fn(),
    ) where
        R: Fn(String) -> F,
        F: Future<Output = std::io::Result<Vec<Ipv4Addr>>> + Send + 'static,
    {
        let mut asking = tokio::task::JoinSet::new();
        let mut in_flight: HashMap<tokio::task::Id, String> = HashMap::new();
        let mut failing: BTreeSet<String> = BTreeSet::new();
        let mut next = tokio::time::Instant::now();
        loop {
            let everyone = tokio::time::Instant::now() >= next;
            if everyone {
                next = tokio::time::Instant::now() + every;
            }
            let renewed = std::mem::take(&mut *lock(&self.renewed));
            for name in &renewed {
                failing.remove(name);
            }
            let names: Vec<String> = {
                let wanted = lock(&self.wanted);
                let known = lock(&self.known);
                wanted
                    .iter()
                    .filter(|name| !in_flight.values().any(|asked| asked == *name))
                    .filter(|name| {
                        everyone || !(known.contains_key(*name) || failing.contains(*name))
                    })
                    .cloned()
                    .collect()
            };
            for name in names {
                let answer = tokio::time::timeout(at_most, resolve(name.clone()));
                in_flight.insert(asking.spawn(answer).id(), name);
            }
            let answered = tokio::select! {
                Some(answered) = asking.join_next_with_id() => answered,
                () = self.asked.notified() => continue,
                () = tokio::time::sleep_until(next) => continue,
            };
            let (id, found) = match answered {
                Ok((id, Ok(Ok(found)))) if !found.is_empty() => (id, Ok(found)),
                Ok((id, Ok(Ok(_)))) => (id, Err(String::from("it resolves to no IPv4 address"))),
                Ok((id, Ok(Err(error)))) => (id, Err(format!("it does not resolve: {error}"))),
                Ok((id, Err(_))) => (
                    id,
                    Err(format!("it took longer than {at_most:?} to resolve")),
                ),
                Err(error) => (
                    error.id(),
                    Err(format!("its lookup ended without an answer: {error}")),
                ),
            };
            let Some(name) = in_flight.remove(&id) else {
                continue;
            };
            match found {
                Ok(found) => {
                    failing.remove(&name);
                    if self.found(&name, found) {
                        changed();
                    }
                }
                Err(why) => {
                    if failing.insert(name.clone()) {
                        tracing::warn!(%name, why, "a node's name gives no addresses: its last addresses are kept");
                    }
                }
            }
        }
    }

    /// Takes `found` as `name`'s addresses, while it is still asked for, and
    /// says whether they changed.
    fn found(&self, name: &str, mut found: Vec<Ipv4Addr>) -> bool {
        found.sort_unstable();
        found.dedup();
        if !lock(&self.wanted).contains(name) {
            return false;
        }
        let count = found.len();
        let before = lock(&self.known).insert(name.to_owned(), found.clone());
        match before {
            Some(before) if before == found => false,
            Some(_) => {
                tracing::info!(%name, addresses = count, "a node's name now gives other addresses; they are kept from the machines");
                true
            }
            None => {
                tracing::info!(%name, addresses = count, "a node's name resolved; its addresses are kept from the machines");
                true
            }
        }
    }
}

/// Every IPv4 address `name` resolves to.
pub async fn resolve(name: String) -> std::io::Result<Vec<Ipv4Addr>> {
    Ok(tokio::net::lookup_host((name.as_str(), 0))
        .await?
        .filter_map(|found| match found.ip() {
            IpAddr::V4(address) => Some(address),
            IpAddr::V6(_) => None,
        })
        .collect())
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    const CONTROL: Ipv4Addr = Ipv4Addr::new(192, 168, 0, 30);
    const MOVED: Ipv4Addr = Ipv4Addr::new(192, 168, 0, 31);
    const QUICK: Duration = Duration::from_millis(20);

    static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// Held by every test that runs [`Resolved::keep`], so that the one that
    /// counts warnings sees its own alone: a callsite another thread uses
    /// at once is not seen by a subscriber set for this thread.
    async fn alone() -> tokio::sync::MutexGuard<'static, ()> {
        ONE_AT_A_TIME.lock().await
    }

    async fn settled(resolved: &Resolved, names: &[&str], name: &str, wanted: &[Ipv4Addr]) {
        for _ in 0..200 {
            resolved.addresses(names.iter().copied());
            if lock(&resolved.known).get(name).map(Vec::as_slice) == Some(wanted) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{name} never came to {wanted:?}");
    }

    #[derive(Clone, Copy)]
    enum Answer {
        Addresses(&'static [Ipv4Addr]),
        Fails,
        Hangs,
    }

    fn resolver(
        answers: Arc<Mutex<BTreeMap<String, Answer>>>,
        asked: Arc<AtomicUsize>,
    ) -> impl Fn(String) -> std::pin::Pin<Box<dyn Future<Output = std::io::Result<Vec<Ipv4Addr>>> + Send>>
    {
        move |name| {
            asked.fetch_add(1, Ordering::SeqCst);
            let answer = lock(&answers).get(&name).copied().unwrap_or(Answer::Fails);
            Box::pin(async move {
                match answer {
                    Answer::Addresses(found) => Ok(found.to_vec()),
                    Answer::Fails => Err(std::io::Error::other("no name server answers")),
                    Answer::Hangs => std::future::pending().await,
                }
            })
        }
    }

    fn answering(pairs: &[(&str, Answer)]) -> Arc<Mutex<BTreeMap<String, Answer>>> {
        Arc::new(Mutex::new(
            pairs
                .iter()
                .map(|(name, answer)| ((*name).to_owned(), *answer))
                .collect(),
        ))
    }

    #[tokio::test]
    async fn a_name_is_resolved_aside_and_its_addresses_follow_the_answer() {
        let _alone = alone().await;
        let resolved = Arc::new(Resolved::default());
        let answers = answering(&[("ctl.example", Answer::Addresses(&[CONTROL]))]);
        let changes = Arc::new(AtomicUsize::new(0));
        assert!(resolved.addresses(["ctl.example"]).is_empty());
        let kept = {
            let changes = Arc::clone(&changes);
            tokio::spawn(Arc::clone(&resolved).keep(
                resolver(Arc::clone(&answers), Arc::default()),
                QUICK,
                QUICK,
                move || {
                    changes.fetch_add(1, Ordering::SeqCst);
                },
            ))
        };
        settled(&resolved, &["ctl.example"], "ctl.example", &[CONTROL]).await;
        assert_eq!(changes.load(Ordering::SeqCst), 1);
        lock(&answers).insert(
            "ctl.example".to_owned(),
            Answer::Addresses(&[MOVED, CONTROL, MOVED]),
        );
        settled(
            &resolved,
            &["ctl.example"],
            "ctl.example",
            &[CONTROL, MOVED],
        )
        .await;
        assert_eq!(changes.load(Ordering::SeqCst), 2);
        assert!(resolved.addresses([]).is_empty());
        kept.abort();
    }

    async fn keeps_the_last_addresses_when(then: Answer) {
        let resolved = Arc::new(Resolved::default());
        let answers = answering(&[("ctl.example", Answer::Addresses(&[CONTROL]))]);
        let asked = Arc::new(AtomicUsize::new(0));
        resolved.addresses(["ctl.example"]);
        let kept = tokio::spawn(Arc::clone(&resolved).keep(
            resolver(Arc::clone(&answers), Arc::clone(&asked)),
            QUICK,
            QUICK,
            || {},
        ));
        settled(&resolved, &["ctl.example"], "ctl.example", &[CONTROL]).await;
        lock(&answers).insert("ctl.example".to_owned(), then);
        let before = asked.load(Ordering::SeqCst);
        while asked.load(Ordering::SeqCst) < before + 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(QUICK * 2).await;
        assert_eq!(resolved.addresses(["ctl.example"]), [CONTROL]);
        kept.abort();
    }

    #[tokio::test]
    async fn a_resolver_that_fails_keeps_the_last_addresses() {
        let _alone = alone().await;
        keeps_the_last_addresses_when(Answer::Fails).await;
    }

    #[tokio::test]
    async fn a_name_that_gives_no_ipv4_address_keeps_the_last_addresses() {
        let _alone = alone().await;
        keeps_the_last_addresses_when(Answer::Addresses(&[])).await;
    }

    #[tokio::test]
    async fn a_name_that_takes_too_long_keeps_the_last_addresses() {
        let _alone = alone().await;
        keeps_the_last_addresses_when(Answer::Hangs).await;
    }

    async fn a_name_without_addresses_waits_for_the_next_round(answer: Answer) {
        const ROUND: Duration = Duration::from_millis(100);
        let resolved = Arc::new(Resolved::default());
        let asked = Arc::new(AtomicUsize::new(0));
        resolved.addresses(["nx.example"]);
        let kept = tokio::spawn(Arc::clone(&resolved).keep(
            resolver(answering(&[("nx.example", answer)]), Arc::clone(&asked)),
            ROUND,
            QUICK,
            || {},
        ));
        tokio::time::sleep(ROUND * 10).await;
        kept.abort();
        let asked = asked.load(Ordering::SeqCst);
        assert!(
            (2..=15).contains(&asked),
            "asked {asked} times in ten rounds"
        );
    }

    #[tokio::test]
    async fn a_name_that_fails_is_asked_again_at_the_next_round_and_not_before() {
        let _alone = alone().await;
        a_name_without_addresses_waits_for_the_next_round(Answer::Fails).await;
    }

    #[tokio::test]
    async fn a_name_with_no_ipv4_address_is_asked_again_at_the_next_round_and_not_before() {
        let _alone = alone().await;
        a_name_without_addresses_waits_for_the_next_round(Answer::Addresses(&[])).await;
    }

    #[tokio::test]
    async fn a_name_that_takes_too_long_is_asked_again_at_the_next_round_and_not_before() {
        let _alone = alone().await;
        a_name_without_addresses_waits_for_the_next_round(Answer::Hangs).await;
    }

    #[tokio::test]
    async fn a_name_is_asked_once_at_a_time() {
        let _alone = alone().await;
        let resolved = Arc::new(Resolved::default());
        let asked = Arc::new(AtomicUsize::new(0));
        resolved.addresses(["hangs.example"]);
        let kept = tokio::spawn(Arc::clone(&resolved).keep(
            resolver(
                answering(&[("hangs.example", Answer::Hangs)]),
                Arc::clone(&asked),
            ),
            QUICK,
            Duration::from_secs(30),
            || {},
        ));
        tokio::time::sleep(QUICK * 25).await;
        kept.abort();
        assert_eq!(asked.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_lookup_that_ends_without_an_answer_is_asked_again() {
        let _alone = alone().await;
        let resolved = Arc::new(Resolved::default());
        let asked = Arc::new(AtomicUsize::new(0));
        resolved.addresses(["ctl.example"]);
        let kept = {
            let asked = Arc::clone(&asked);
            tokio::spawn(Arc::clone(&resolved).keep(
                move |_| {
                    let first = asked.fetch_add(1, Ordering::SeqCst) == 0;
                    async move {
                        if first {
                            panic!("the first lookup breaks");
                        }
                        Ok(vec![CONTROL])
                    }
                },
                QUICK,
                QUICK,
                || {},
            ))
        };
        settled(&resolved, &["ctl.example"], "ctl.example", &[CONTROL]).await;
        kept.abort();
    }

    #[tokio::test]
    async fn a_failing_name_given_up_and_wanted_again_is_asked_at_once() {
        let _alone = alone().await;
        let resolved = Arc::new(Resolved::default());
        let asked = Arc::new(AtomicUsize::new(0));
        resolved.addresses(["nx.example"]);
        let kept = tokio::spawn(Arc::clone(&resolved).keep(
            resolver(answering(&[]), Arc::clone(&asked)),
            Duration::from_secs(30),
            QUICK,
            || {},
        ));
        while asked.load(Ordering::SeqCst) < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(QUICK).await;
        resolved.addresses([]);
        resolved.addresses(["nx.example"]);
        tokio::time::sleep(QUICK * 5).await;
        kept.abort();
        assert_eq!(asked.load(Ordering::SeqCst), 2);
    }

    struct Warnings(Arc<AtomicUsize>);

    impl tracing::Subscriber for Warnings {
        fn register_callsite(
            &self,
            _: &'static tracing::Metadata<'static>,
        ) -> tracing::subscriber::Interest {
            tracing::subscriber::Interest::always()
        }
        fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
            Some(tracing::level_filters::LevelFilter::TRACE)
        }
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            if *event.metadata().level() == tracing::Level::WARN {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[tokio::test]
    async fn a_lookup_longer_than_a_round_is_asked_once_a_time_and_warned_once_a_streak() {
        let _alone = alone().await;
        let warned = Arc::new(AtomicUsize::new(0));
        let _counting = tracing::subscriber::set_default(Warnings(Arc::clone(&warned)));
        tracing::callsite::rebuild_interest_cache();
        let resolved = Arc::new(Resolved::default());
        let answers = answering(&[("slow.example", Answer::Hangs)]);
        let asked = Arc::new(AtomicUsize::new(0));
        resolved.addresses(["slow.example"]);
        let kept = tokio::spawn(Arc::clone(&resolved).keep(
            resolver(Arc::clone(&answers), Arc::clone(&asked)),
            QUICK,
            QUICK * 5,
            || {},
        ));
        tokio::time::sleep(QUICK * 27).await;
        let slow = asked.load(Ordering::SeqCst);
        assert!(
            (3..=6).contains(&slow),
            "asked {slow} times in five lookups' time"
        );
        assert_eq!(warned.load(Ordering::SeqCst), 1);
        lock(&answers).insert("slow.example".to_owned(), Answer::Addresses(&[CONTROL]));
        settled(&resolved, &["slow.example"], "slow.example", &[CONTROL]).await;
        lock(&answers).insert("slow.example".to_owned(), Answer::Fails);
        let before = asked.load(Ordering::SeqCst);
        while asked.load(Ordering::SeqCst) < before + 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        kept.abort();
        assert_eq!(warned.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_name_that_hangs_holds_up_no_other() {
        let _alone = alone().await;
        let resolved = Arc::new(Resolved::default());
        let answers = answering(&[
            ("hangs.example", Answer::Hangs),
            ("ctl.example", Answer::Addresses(&[CONTROL])),
        ]);
        resolved.addresses(["hangs.example"]);
        let kept = tokio::spawn(Arc::clone(&resolved).keep(
            resolver(answers, Arc::default()),
            Duration::from_secs(30),
            Duration::from_secs(30),
            || {},
        ));
        tokio::time::sleep(Duration::from_millis(100)).await;
        let asked = tokio::time::Instant::now();
        settled(
            &resolved,
            &["hangs.example", "ctl.example"],
            "ctl.example",
            &[CONTROL],
        )
        .await;
        assert!(
            asked.elapsed() < Duration::from_secs(1),
            "{:?}",
            asked.elapsed()
        );
        kept.abort();
    }
}
