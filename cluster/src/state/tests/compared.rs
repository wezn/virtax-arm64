//! Every kind held as a table has its line of how its rows are compared,
//! so that a new kind is noticed: kept from the raise to the fifth rules'
//! own test.

use crate::state::Tables;

/// How a held kind's rows are compared between two states that ought to be the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Order {
    /// In the order they stand: the kind's order decides an outcome and
    /// still waits for its carrier (`rules::fifth::WAITING`), so the raise
    /// leaves it as it was put.
    Standing,
    /// As a set: the raise puts the kind in key order, and its order
    /// decides nothing.
    Free,
    /// Not as rows: an order kept beside its kind, written from the raise
    /// on. What it must say is compared instead: the kind's taken order.
    Beside,
    /// The pool's places, as a set, without the free ones: from the fifth
    /// rules a free place is left out of the listing the raise writes (the
    /// store keeps the places by runs), while one given back after it stays
    /// listed free; both say the place is free.
    Places,
}

/// Every kind held as a table, by field, with how its rows are compared.
const ORDERS: &[(&str, Order)] = &[
    ("members", Order::Free),
    ("machines", Order::Free),
    ("networks", Order::Free),
    ("disks", Order::Free),
    ("points", Order::Free),
    ("ranges", Order::Free),
    ("ports", Order::Free),
    ("gateways", Order::Free),
    ("hosts", Order::Free),
    ("zones", Order::Free),
    ("certificates", Order::Free),
    ("own_names", Order::Free),
    ("stores", Order::Free),
    ("keys", Order::Free),
    ("challenges", Order::Free),
    ("accounts", Order::Free),
    ("volumes", Order::Free),
    ("segments", Order::Places),
    ("layers", Order::Free),
    ("taken", Order::Free),
    ("regions", Order::Free),
    ("sessions", Order::Free),
    ("people", Order::Free),
    ("attempts", Order::Free),
    ("pairings", Order::Free),
    ("making", Order::Free),
    ("images", Order::Free),
    ("listeners", Order::Free),
    ("control_builds", Order::Free),
    ("reported", Order::Free),
    ("carried", Order::Free),
    ("point_on", Order::Free),
    ("credentials", Order::Free),
    ("pools", Order::Free),
    ("pool_sizes", Order::Free),
    ("called_off", Order::Free),
    ("asked_on", Order::Free),
    ("control_applies", Order::Free),
    ("members_taken", Order::Beside),
    ("counted", Order::Beside),
    ("networks_taken", Order::Beside),
    ("ports_taken", Order::Beside),
    ("gateways_taken", Order::Beside),
    ("machines_taken", Order::Beside),
    ("hosts_taken", Order::Beside),
    ("zones_taken", Order::Beside),
    ("certificates_taken", Order::Beside),
    ("stores_taken", Order::Beside),
    ("keys_taken", Order::Beside),
    ("credentials_taken", Order::Beside),
    ("points_taken", Order::Beside),
    ("disks_taken", Order::Beside),
    ("pins_held", Order::Free),
    ("waiting_said", Order::Free),
];

#[test]
fn every_held_kind_has_its_line_of_how_its_rows_are_compared() {
    let named: Vec<&str> = ORDERS.iter().map(|(name, _)| *name).collect();
    assert_eq!(named, Tables::FIELDS);
    for (name, order) in ORDERS {
        let waits = crate::rules::fifth::WAITING
            .iter()
            .any(|waiting| waiting.kind == *name);
        assert_eq!(
            *order == Order::Standing,
            waits,
            "{name}: a kind stands as it was put across the raise exactly while its order waits for a carrier"
        );
    }
}
