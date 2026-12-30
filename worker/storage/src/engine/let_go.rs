use std::sync::Arc;
use std::time::{Duration, Instant};

use super::super::EngineError;
use super::super::cluster::{AnyLayer, LayerName, Told, VolumeName};
use super::super::layer::Layer;
use super::super::pool::LetGo;
use super::Engine;

impl Engine {
    /// Marks `layers` of `volume`, whose record is gone, as removed: the
    /// guest's writes waiting for room end, and each layer's push ends
    /// before it writes anything more to the pool. Done before the volume's
    /// blocks are let go of, so that no write is appended after.
    pub fn mark_removed(&self, layers: &[LayerName]) {
        for layer in self.named(layers) {
            layer.removed();
        }
    }

    /// Lets go of `volume`, whose record is gone, and of `layers`, those of
    /// its layers no other user in the record has: nothing is frozen, pushed
    /// or kept of them. Told let go only once nothing of them is on its way
    /// to the pool: every push thread of theirs returned, and every place
    /// they hold let go of by its pool (a bucket's puts of it settled). Not
    /// within `within`, it fails and lets nothing go: the places stay held.
    /// A bucket's patience with a put on its way (150 s) can outlast
    /// `within` (60 s from the worker's order): the let-go then fails and
    /// holds the places, rightly, and says so, until it is ordered again.
    pub fn let_go_removed(
        &self,
        volume: &VolumeName,
        layers: &[LayerName],
        within: Duration,
    ) -> Result<(), EngineError> {
        let letting = self.letting_go_of(volume);
        let until = Instant::now() + within;
        let named = self.named(layers);
        for layer in &named {
            layer.removed();
        }
        for layer in &named {
            while !layer.pushes_ended() {
                if Instant::now() >= until {
                    return Err(EngineError::Invalid(format!(
                        "volume {volume}: a write of layer {} to the pool has not answered within {within:?}; its places stay held",
                        layer.name
                    )));
                }
                layer.wait_changed(Duration::from_millis(20));
            }
        }
        let segment = self.shared.segment;
        for layer in &named {
            for place in layer.every_place() {
                loop {
                    match place.pool.give_back(place.at, segment) {
                        Ok(LetGo::Done) => break,
                        Ok(LetGo::NotYet) if Instant::now() < until => {
                            std::thread::sleep(Duration::from_millis(20));
                        }
                        Ok(LetGo::NotYet) => {
                            return Err(EngineError::Invalid(format!(
                                "volume {volume}: a write of layer {} to pool {} at {} is still on its way after {within:?}; its places stay held",
                                layer.name, place.name, place.at
                            )));
                        }
                        Err(failure) => {
                            return Err(EngineError::Invalid(format!(
                                "volume {volume}: pool {} did not let go of {} of layer {}: {failure}; its places stay held",
                                place.name, place.at, layer.name
                            )));
                        }
                    }
                }
            }
        }
        // Nor is a segment of theirs given back while a put of it was on its
        // way still kept from the cluster: told let go, the cluster lets go
        // of every place they hold there (see `Engine::kept_handed_back`).
        let theirs: Vec<AnyLayer> = layers.iter().cloned().map(AnyLayer::Disk).collect();
        self.kept_handed_back(volume, &theirs, until)?;
        let opening = self.forgetting.read().map_err(|_| EngineError::Stopped)?;
        self.forget_held_strays_of(volume);
        let slot = self
            .volumes
            .lock()
            .map_err(|_| EngineError::Stopped)?
            .remove(volume);
        drop(slot.and_then(|slot| slot.lock().ok()?.take()));
        for layer in &named {
            layer.store.fetches_ended();
            if let Ok(mut known) = self.layers.lock() {
                known.remove(&layer.name);
            }
            if let Ok(mut pushing) = self.pushing.lock() {
                pushing.retain(|held| !Arc::ptr_eq(held, layer));
            }
            super::remove_layer_dir(layer)?;
        }
        drop(opening);
        tracing::info!(%volume, layers = named.len(), "a volume whose record is gone is let go: nothing of it is on its way to the pool");
        letting.end();
        self.shared.tell(Told::LetGo(volume.clone()));
        Ok(())
    }

    fn named(&self, layers: &[LayerName]) -> Vec<Arc<Layer>> {
        layers.iter().filter_map(|name| self.known(name)).collect()
    }
}
