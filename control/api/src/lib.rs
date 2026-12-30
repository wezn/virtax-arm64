macro_rules! services {
    ($($module:ident => $package:literal),* $(,)?) => {$(
        pub mod $module {
            tonic::include_proto!($package);
        }
    )*};
}

services! {
    cluster => "virtax.control.cluster",
    network => "virtax.control.network",
    machine => "virtax.control.machine",
    point => "virtax.control.point",
    range => "virtax.control.range",
    port => "virtax.control.port",
    gateway => "virtax.control.gateway",
    host => "virtax.control.host",
    zone => "virtax.control.zone",
    issuer => "virtax.control.issuer",
    certificate => "virtax.control.certificate",
    secret => "virtax.control.secret",
    registry => "virtax.control.registry",
    access => "virtax.control.access",
    host_service => "virtax.control.host_service",
    guest_service => "virtax.control.guest_service",
    inside => "virtax.control.inside",
    fs => "virtax.control.fs",
    license => "virtax.control.license",
    usage_reports => "virtax.control.usage_reports",
}

#[expect(
    clippy::wrong_self_convention,
    reason = "the operations fromImage and fromUrl are the spec's names"
)]
pub mod disk {
    tonic::include_proto!("virtax.control.disk");
}

pub const PORT: u16 = 7400;

/// How long a pairing waits to be approved, and so how long a wait on it
/// may be held.
pub const PAIRING_LASTS: std::time::Duration = std::time::Duration::from_secs(600);

pub const METHODS: &[(&str, &[&str])] = include!(concat!(env!("OUT_DIR"), "/methods.rs"));

pub mod proof {
    use tonic::metadata::{Ascii, MetadataMap, MetadataValue};

    pub const METADATA: &str = "authorization";
    const SCHEME: &str = "Bearer ";

    #[derive(Debug, thiserror::Error)]
    #[error("a proof cannot travel in metadata")]
    pub struct Unsendable;

    #[derive(Clone, Debug)]
    pub struct Proof(MetadataValue<Ascii>);

    impl Proof {
        pub fn new(token_or_secret: &str) -> Result<Self, Unsendable> {
            format!("{SCHEME}{token_or_secret}")
                .parse()
                .map(Self)
                .map_err(|_| Unsendable)
        }

        pub fn carry(&self, metadata: &mut MetadataMap) {
            metadata.insert(METADATA, self.0.clone());
        }
    }

    impl tonic::service::Interceptor for Proof {
        fn call(
            &mut self,
            mut request: tonic::Request<()>,
        ) -> Result<tonic::Request<()>, tonic::Status> {
            self.carry(request.metadata_mut());
            Ok(request)
        }
    }

    pub fn carried(metadata: &MetadataMap) -> Option<&str> {
        metadata
            .get(METADATA)?
            .to_str()
            .ok()?
            .strip_prefix(SCHEME)
            .filter(|proof| !proof.is_empty())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn a_carried_proof_is_read_back() {
            let mut metadata = MetadataMap::new();
            Proof::new("secret").unwrap().carry(&mut metadata);
            assert_eq!(carried(&metadata), Some("secret"));
        }

        #[test]
        fn nothing_but_a_bearer_proof_counts() {
            let mut metadata = MetadataMap::new();
            assert_eq!(carried(&metadata), None);
            metadata.insert(METADATA, "Basic secret".parse().unwrap());
            assert_eq!(carried(&metadata), None);
        }
    }
}

/// Where a follower of the cluster's events goes on after its stream ended or broke. Several events can share one
/// position, the events of one change, and `after` gives only those past it: a follower that went on after the last
/// position it saw would miss what of that position had not come yet. So it asks from the position before, and drops
/// what comes again: what is before the last position, and what it was given already at it.
pub mod followed_again {
    use crate::cluster::{Event, event::What};

    #[derive(Debug, Default, Clone)]
    pub struct FollowedAgain {
        last: Option<u64>,
        given: Vec<Option<What>>,
        again: Vec<Option<What>>,
    }

    impl FollowedAgain {
        /// The `after` to follow with: `from` while nothing has come, else the position before the last one seen.
        pub fn after(&mut self, from: Option<u64>) -> Option<u64> {
            match self.last {
                Some(last) => {
                    self.again.clone_from(&self.given);
                    Some(last.saturating_sub(1))
                }
                None => from,
            }
        }

        /// Whether `event` is new to the follower, not one it was given already; it counts as given.
        pub fn fresh(&mut self, event: &Event) -> bool {
            match self.last {
                Some(last) if event.at < last => false,
                Some(last) if event.at == last => {
                    match self.again.iter().position(|said| *said == event.what) {
                        Some(found) => {
                            self.again.remove(found);
                            false
                        }
                        None => {
                            self.given.push(event.what.clone());
                            true
                        }
                    }
                }
                _ => {
                    self.last = Some(event.at);
                    self.given = vec![event.what.clone()];
                    self.again.clear();
                    true
                }
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::cluster::{DiskReady, LeaderElected};

        fn event(at: u64, disk: &str) -> Event {
            Event {
                at,
                time: None,
                what: Some(What::DiskReady(DiskReady {
                    disk: disk.to_owned(),
                })),
            }
        }

        #[test]
        fn a_stream_cut_inside_a_position_goes_on_from_the_one_before_and_gives_each_event_once() {
            let mut followed = FollowedAgain::default();
            assert_eq!(followed.after(Some(9)), Some(9));
            assert!(followed.fresh(&event(10, "a")));
            assert!(followed.fresh(&event(11, "b")));
            assert_eq!(followed.after(Some(9)), Some(10));
            let again: Vec<_> = [event(11, "b"), event(11, "c"), event(12, "d")]
                .into_iter()
                .filter(|one| followed.fresh(one))
                .collect();
            assert_eq!(again, [event(11, "c"), event(12, "d")]);
        }

        #[test]
        fn what_is_before_the_last_position_or_given_at_it_already_is_dropped_whatever_its_time() {
            let mut followed = FollowedAgain::default();
            assert!(followed.fresh(&event(1, "a")));
            assert!(followed.fresh(&event(1, "b")));
            assert_eq!(
                followed.after(None),
                Some(0),
                "0 asks for all the node keeps"
            );
            let mut stamped = event(1, "a");
            stamped.time = Some(prost_types::Timestamp {
                seconds: 1,
                nanos: 0,
            });
            let leader = Event {
                at: 1,
                time: None,
                what: Some(What::LeaderElected(LeaderElected {
                    node: "c-1".to_owned(),
                })),
            };
            let again: Vec<_> = [event(0, "z"), stamped, event(1, "b"), leader.clone()]
                .into_iter()
                .filter(|one| followed.fresh(one))
                .collect();
            assert_eq!(again, [leader]);
        }

        #[test]
        fn an_event_told_twice_in_one_position_is_given_twice_when_it_comes_twice_again() {
            let mut followed = FollowedAgain::default();
            assert!(followed.fresh(&event(5, "a")));
            assert!(followed.fresh(&event(5, "a")));
            followed.after(None);
            assert!(!followed.fresh(&event(5, "a")));
            assert!(!followed.fresh(&event(5, "a")));
            assert!(followed.fresh(&event(5, "a")), "a third is new");
        }
    }
}
