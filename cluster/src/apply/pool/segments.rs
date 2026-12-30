//! The one way to the pool's places: every read and write of the state's
//! segments outside this module goes through the calls here.
//!
//! The order of the places is part of the agreed state, and so of every
//! state encoded: a place is listed where it was first named (a grant or a
//! whole that names a place not listed yet lists it last), it never moves
//! and is never taken out, and only its use (held, sealed or free) changes.
//! Every list these calls give is in that order, its position order; none
//! comes from the order of a map.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use super::{layer_of, proto};
use crate::state::places::{ByHolder, ByLayer, CHUNK, LayerKey};
use crate::state::{Derived, PlaceTaken, PlaceWrite, Places, State};
use proto::segment::{Held, Use};

/// The pool's places as a state lists them.
#[derive(Clone, Copy)]
pub struct Segments<'a> {
    places: &'a Places,
    counted: &'a Derived,
}

/// How many places of a pool volume are held and sealed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub held: u64,
    pub sealed: u64,
}

impl<'a> Segments<'a> {
    pub(crate) fn of(places: &'a Places, counted: &'a Derived) -> Self {
        Self { places, counted }
    }

    /// The pool volumes the figures name: those where somebody has a place,
    /// as a node restarted from its store, which lists no free place, has
    /// them.
    fn named_volumes(self) -> impl Iterator<Item = &'a str> {
        self.counted.pool_volumes()
    }

    /// How many places are listed.
    pub fn len(self) -> u64 {
        self.places.listed()
    }

    pub fn is_empty(self) -> bool {
        self.places.listed() == 0
    }

    /// Every place listed, in position order: a walk of every place.
    pub fn iter(self) -> impl Iterator<Item = &'a proto::Segment> + use<'a> {
        self.places.rows()
    }

    /// The places held or sealed for `layer`, with their positions, in
    /// position order.
    pub fn on_layer(
        self,
        layer: &proto::StoredLayerName,
    ) -> impl Iterator<Item = (u64, &'a proto::Segment)> + use<'a> {
        self.places.on::<ByLayer>(&LayerKey::of(layer))
    }

    /// The places `by` holds for `layer` (or for no layer), with their
    /// positions, in position order.
    pub fn held_by_any(
        self,
        by: &str,
        layer: Option<&proto::StoredLayerName>,
    ) -> impl Iterator<Item = (u64, &'a proto::Segment)> + use<'a> {
        self.places
            .on::<ByHolder>(&(String::from(by), layer.map(LayerKey::of)))
    }

    /// Every place `by` holds, for any layer or none, with its position, in
    /// the order of the layers and then of the positions.
    pub fn held_by_holder(
        self,
        by: &str,
    ) -> impl Iterator<Item = (u64, &'a proto::Segment)> + use<'a> {
        let holder = String::from(by);
        self.places
            .within::<ByHolder>((String::from(by), None)..)
            .take_while(move |(_, segment)| {
                matches!(&segment.r#use, Some(Use::Held(held)) if held.by == holder)
            })
    }

    /// Every layer some place is held or sealed for, in the index's order:
    /// a walk of the layers, not of the places.
    pub fn layers(self) -> impl Iterator<Item = &'a LayerKey> + use<'a> {
        self.places.values::<ByLayer>()
    }

    /// How many places are held or sealed for the layer `layer` names: a
    /// count kept by the index, never a walk of them.
    pub fn count_on_key(self, layer: &LayerKey) -> u64 {
        self.places.count::<ByLayer>(layer)
    }

    /// The places held or sealed for the layer `layer` names, with their
    /// positions, in position order.
    pub fn on_key(
        self,
        layer: &LayerKey,
    ) -> impl Iterator<Item = (u64, &'a proto::Segment)> + use<'a> {
        self.places.on::<ByLayer>(layer)
    }

    /// The places as they are held, for the tests that hold their indexes
    /// against a scan.
    #[cfg(test)]
    pub(crate) fn held(self) -> &'a Places {
        self.places
    }

    /// Every place listed with its position, in position order: a walk of
    /// every place.
    pub fn positioned(self) -> impl Iterator<Item = (u64, &'a proto::Segment)> + use<'a> {
        self.places.positioned()
    }

    /// The place at `position`.
    pub fn get(self, position: u64) -> Option<&'a proto::Segment> {
        self.places.get(position)
    }

    /// The first place listed at `at` of pool volume `on`, with its
    /// position.
    pub fn at(self, on: &str, at: u64) -> Option<(u64, &'a proto::Segment)> {
        self.places.first(on, at)
    }

    /// Whether any place is held or sealed for `layer`.
    pub fn has_layer(self, layer: &proto::StoredLayerName) -> bool {
        self.places.count::<ByLayer>(&LayerKey::of(layer)) > 0
    }

    /// How many places are held or sealed for `layer`.
    pub fn count_of(self, layer: &proto::StoredLayerName) -> usize {
        let count = self.places.count::<ByLayer>(&LayerKey::of(layer));
        usize::try_from(count).unwrap_or(usize::MAX)
    }

    /// For each of `layers`, how many places are held or sealed for it: a
    /// table to look in, never to list.
    pub fn count_each(
        self,
        layers: &HashSet<proto::StoredLayerName>,
    ) -> std::collections::HashMap<&'a proto::StoredLayerName, u32> {
        let mut counts = std::collections::HashMap::new();
        for layer in layers {
            let key = LayerKey::of(layer);
            let count = self.places.count::<ByLayer>(&key);
            let named = self
                .places
                .on::<ByLayer>(&key)
                .find_map(|(_, segment)| layer_of(segment));
            if let Some(named) = named {
                counts.insert(named, u32::try_from(count).unwrap_or(u32::MAX));
            }
        }
        counts
    }

    /// The places held for `layer`, by any worker, in position order.
    pub fn held_for(
        self,
        layer: &proto::StoredLayerName,
    ) -> impl Iterator<Item = (&'a proto::Segment, &'a Held)> + use<'a> {
        self.places
            .on::<ByLayer>(&LayerKey::of(layer))
            .filter_map(|(_, segment)| match &segment.r#use {
                Some(Use::Held(held)) => Some((segment, held)),
                _ => None,
            })
    }

    /// Whether any worker holds a place for `layer`.
    pub fn is_held(self, layer: &proto::StoredLayerName) -> bool {
        self.held_for(layer).next().is_some()
    }

    /// The places `by` holds for `layer`, in position order.
    pub fn held_by(
        self,
        by: &str,
        layer: &proto::StoredLayerName,
    ) -> impl Iterator<Item = &'a proto::Segment> + use<'a> {
        self.places
            .on::<ByHolder>(&(String::from(by), Some(LayerKey::of(layer))))
            .map(|(_, segment)| segment)
    }

    /// Whether `by` holds the place at `at` of `on` for `layer`: some
    /// listing of that place does. Its listings read, no other.
    pub fn holds(
        self,
        on: &str,
        at: u64,
        by: &str,
        layer: Option<&proto::StoredLayerName>,
    ) -> bool {
        let layer = layer.map(LayerKey::of);
        self.places
            .listed_at(on, at)
            .any(|(_, segment)| match &segment.r#use {
                Some(Use::Held(held)) => {
                    held.by == by && held.layer.as_ref().map(LayerKey::of) == layer
                }
                _ => false,
            })
    }

    /// How many of the places of pool volume `on` from `from` up to `to` are
    /// held or sealed, each place listed counted: the counts of the grid's
    /// chunks it covers whole read, and the places at its two edges.
    pub fn used_in(self, on: &str, from: u64, to: u64) -> usize {
        let edge = |from: u64, to: u64| {
            self.places
                .listed_in(on, from, to)
                .filter(|(_, place)| matches!(place.r#use, Some(Use::Held(_) | Use::Sealed(_))))
                .count()
        };
        if from >= to {
            return 0;
        }
        let (first, end) = (from.div_ceil(CHUNK), to / CHUNK);
        let covered = first
            .checked_mul(CHUNK)
            .zip(end.checked_mul(CHUNK))
            .filter(|_| first < end);
        let Some((whole_from, whole_to)) = covered else {
            return edge(from, to);
        };
        let whole =
            usize::try_from(self.counted.pool_taken_chunks(on, first, end)).unwrap_or(usize::MAX);
        whole
            .saturating_add(edge(from, whole_from))
            .saturating_add(edge(whole_to, to))
    }

    /// How many places of pool volume `on` are held or sealed, each place
    /// listed counted.
    pub fn used_on(self, on: &str) -> u64 {
        self.counted.pool_taken_on(on)
    }

    /// Every place of pool volume `on` from `from` up to `to` that some
    /// listing holds or seals, by where it lies, in no set order: the places
    /// listed there read, no other.
    pub fn taken_in(self, on: &str, from: u64, to: u64) -> impl Iterator<Item = u64> + 'a {
        self.places
            .listed_in(on, from, to)
            .filter(|(_, place)| matches!(place.r#use, Some(Use::Held(_) | Use::Sealed(_))))
            .map(|(_, place)| place.at)
    }

    /// Whether some listing of the place at `at` of `on` holds or seals it:
    /// its listings read, no other.
    pub fn is_taken(self, on: &str, at: u64) -> bool {
        self.places
            .listed_at(on, at)
            .any(|(_, place)| matches!(place.r#use, Some(Use::Held(_) | Use::Sealed(_))))
    }

    /// Every listing that holds or seals its place, with its position, in
    /// position order: read through the index of layers and the holders'
    /// places held for no layer, and only when those are every listing the
    /// counts say is taken (a place sealed for no layer is in no index) by a
    /// walk of every place instead.
    pub fn taken_listings(self) -> Vec<(u64, &'a proto::Segment)> {
        let mut taken: Vec<(u64, &'a proto::Segment)> = self
            .places
            .values::<ByLayer>()
            .flat_map(|layer| self.places.on::<ByLayer>(layer))
            .chain(
                self.places
                    .values::<ByHolder>()
                    .filter(|(_, layer)| layer.is_none())
                    .flat_map(|holder| self.places.on::<ByHolder>(holder)),
            )
            .collect();
        let counted = self
            .counted
            .pool_volumes()
            .map(|on| self.counted.pool_taken_on(on))
            .fold(0, u64::saturating_add);
        if u64::try_from(taken.len()).ok() != Some(counted) {
            return self
                .places
                .positioned()
                .filter(|(_, segment)| matches!(segment.r#use, Some(Use::Held(_) | Use::Sealed(_))))
                .collect();
        }
        taken.sort_unstable_by_key(|(position, _)| *position);
        taken
    }

    /// The pool volumes some place is listed on, by name.
    pub fn volumes(self) -> BTreeSet<&'a str> {
        self.named_volumes().collect()
    }

    /// For each pool volume a place is listed on, by name, how many of its
    /// places are held and sealed.
    pub fn counts(self) -> BTreeMap<&'a str, Counts> {
        self.named_volumes()
            .map(|on| {
                (
                    on,
                    Counts {
                        held: self.counted.pool_used(on, PlaceTaken::Held),
                        sealed: self.counted.pool_used(on, PlaceTaken::Sealed),
                    },
                )
            })
            .collect()
    }
}

/// Every write of the pool's places, each through the state, which notes
/// it touched: a write finds the positions it changes, each judged by its
/// own place alone, and then gives each its new use.
impl State {
    /// Gives the place at `at` of `on` the use `held`: the first place listed
    /// there, or a new place listed last when none is.
    #[cfg(test)]
    pub(crate) fn hold(&mut self, on: &str, at: u64, held: &Use) {
        match self.segments().at(on, at) {
            Some((position, _)) => self.use_place(position, Some(held.clone())),
            None => {
                self.list_place(proto::Segment {
                    on: String::from(on),
                    at,
                    r#use: Some(held.clone()),
                });
            }
        }
    }

    /// Gives each of `places` the use `held`, as [`State::hold`] of each in
    /// turn would, in one write of the places: a place named twice is held
    /// once.
    pub(crate) fn hold_all<'p>(
        &mut self,
        places: impl IntoIterator<Item = (&'p str, u64)>,
        held: &Use,
    ) {
        let mut named: HashSet<(&str, u64)> = HashSet::new();
        let writes: Vec<PlaceWrite> = places
            .into_iter()
            .filter(|place| named.insert(*place))
            .map(|(on, at)| match self.segments().at(on, at) {
                Some((position, _)) => PlaceWrite::Use(position, Some(held.clone())),
                None => PlaceWrite::List(proto::Segment {
                    on: String::from(on),
                    at,
                    r#use: Some(held.clone()),
                }),
            })
            .collect();
        self.write_places(writes);
    }

    /// Seals for `layer` every place held for it.
    pub(crate) fn seal_layer(&mut self, layer: &proto::StoredLayerName) {
        let held: Vec<u64> = self
            .segments()
            .on_layer(layer)
            .filter(|(_, segment)| matches!(&segment.r#use, Some(Use::Held(_))))
            .map(|(position, _)| position)
            .collect();
        self.use_places(held.into_iter().map(|position| (position, sealed(layer))));
    }

    /// Seals for `layer` the first place listed at `at` of `on`, or a new
    /// place listed last when none is.
    pub(crate) fn seal_at(&mut self, on: &str, at: u64, layer: &proto::StoredLayerName) {
        match self.segments().at(on, at) {
            Some((position, _)) => self.use_place(position, sealed(layer)),
            None => {
                self.list_place(proto::Segment {
                    on: String::from(on),
                    at,
                    r#use: sealed(layer),
                });
            }
        }
    }

    /// Of the places held for `layer`: those `named` are sealed for it, and
    /// `by`'s others are free again.
    pub(crate) fn seal_named(
        &mut self,
        layer: &proto::StoredLayerName,
        named: &BTreeSet<(String, u64)>,
        by: &str,
    ) {
        let changed: Vec<(u64, Option<Use>)> = self
            .segments()
            .on_layer(layer)
            .filter_map(|(position, segment)| {
                let Some(Use::Held(held)) = &segment.r#use else {
                    return None;
                };
                if held.layer.as_ref() != Some(layer) {
                    return None;
                }
                if named.contains(&(segment.on.clone(), segment.at)) {
                    Some((position, sealed(layer)))
                } else if held.by == by {
                    Some((position, free()))
                } else {
                    None
                }
            })
            .collect();
        self.use_places(changed);
    }

    /// Seals for `layer` every place `by` holds for it.
    pub(crate) fn seal_layer_of(&mut self, layer: &proto::StoredLayerName, by: &str) {
        let held: Vec<u64> = self
            .segments()
            .on_layer(layer)
            .filter(|(_, segment)| matches!(&segment.r#use, Some(Use::Held(held)) if held.by == by))
            .map(|(position, _)| position)
            .collect();
        self.use_places(held.into_iter().map(|position| (position, sealed(layer))));
    }

    /// Frees the places sealed for `layer` and those `by` holds for it.
    pub(crate) fn free_layer_of(&mut self, layer: &proto::StoredLayerName, by: &str) {
        let freed: Vec<u64> = self
            .segments()
            .on_layer(layer)
            .filter(|(_, segment)| match &segment.r#use {
                Some(Use::Sealed(sealed)) => sealed.layer.as_ref() == Some(layer),
                Some(Use::Held(held)) => held.by == by && held.layer.as_ref() == Some(layer),
                Some(Use::Free(_)) | None => false,
            })
            .map(|(position, _)| position)
            .collect();
        self.use_places(freed.into_iter().map(|position| (position, free())));
    }

    /// Frees the places sealed for `layer`, and with `held_too` those held
    /// for it as well.
    pub(crate) fn free_layer(&mut self, layer: &proto::StoredLayerName, held_too: bool) {
        let freed: Vec<u64> = self
            .segments()
            .on_layer(layer)
            .filter(|(_, segment)| match &segment.r#use {
                Some(Use::Sealed(sealed)) => sealed.layer.as_ref() == Some(layer),
                Some(Use::Held(held)) => held_too && held.layer.as_ref() == Some(layer),
                Some(Use::Free(_)) | None => false,
            })
            .map(|(position, _)| position)
            .collect();
        self.use_places(freed.into_iter().map(|position| (position, free())));
    }

    /// Frees each place at `places` that `by` holds for `layer`.
    pub(crate) fn give_back(
        &mut self,
        by: &str,
        layer: Option<&proto::StoredLayerName>,
        places: &[proto::SegmentAt],
    ) {
        let named: HashSet<(&str, u64)> = places
            .iter()
            .map(|named| (named.on.as_str(), named.at))
            .collect();
        let freed: Vec<u64> = self
            .segments()
            .held_by_any(by, layer)
            .filter(|(_, segment)| {
                named.contains(&(segment.on.as_str(), segment.at))
                    && matches!(
                        &segment.r#use,
                        Some(Use::Held(held)) if held.by == by && held.layer.as_ref() == layer
                    )
            })
            .map(|(position, _)| position)
            .collect();
        self.use_places(freed.into_iter().map(|position| (position, free())));
    }

    /// Hands the places `from` holds for any of `layers` to `to`.
    pub(crate) fn hand_over(
        &mut self,
        from: &str,
        to: &str,
        layers: &HashSet<proto::StoredLayerName>,
    ) {
        let places = self.segments();
        let handed: Vec<(u64, Use)> = layers
            .iter()
            .flat_map(|layer| places.held_by_any(from, Some(layer)))
            .filter_map(|(position, segment)| match &segment.r#use {
                Some(Use::Held(held))
                    if held.by == from
                        && held
                            .layer
                            .as_ref()
                            .is_some_and(|layer| layers.contains(layer)) =>
                {
                    Some((
                        position,
                        Use::Held(Held {
                            by: String::from(to),
                            ..held.clone()
                        }),
                    ))
                }
                _ => None,
            })
            .collect();
        self.use_places(
            handed
                .into_iter()
                .map(|(position, r#use)| (position, Some(r#use))),
        );
    }
}

pub(super) fn sealed(layer: &proto::StoredLayerName) -> Option<Use> {
    Some(Use::Sealed(proto::segment::Sealed {
        layer: Some(layer.clone()),
    }))
}

pub(super) fn free() -> Option<Use> {
    Some(Use::Free(proto::segment::Free {}))
}
