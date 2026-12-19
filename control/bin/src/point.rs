use tonic::{Request, Response, Status};
use virtax_cluster::proto::{RemovePoint, Removed, UpdatePoint, change::Change};
use virtax_cluster::state::{ByOf, Points};
use virtax_control_api::point::point_server::Point as Service;
use virtax_control_api::point::{
    GetRequest, ListAnswer, ListRequest, ReadyRequest, RemoveAnswer, RemoveRequest, UpdateRequest,
};
use virtax_machine::proto::{NoSuchPoint, Point};

use crate::api::Api;
use crate::failure;
use crate::things::matches;

fn no_such_point(point: &str) -> Status {
    failure::failure(
        tonic::Code::NotFound,
        "no such point",
        "virtax.machine.NoSuchPoint",
        &NoSuchPoint {
            point: point.to_owned(),
        },
    )
}

/// The point `id`, as the state holds it.
fn got(state: &virtax_cluster::state::State, id: &str) -> Result<Point, Status> {
    state
        .table::<Points>()
        .get(&String::from(id))
        .cloned()
        .ok_or_else(|| no_such_point(id))
}

/// What waiting for the point `id` to be ready comes to in `state`: the
/// point once it is ready or failed, its absence, or nothing yet.
fn readied(state: &virtax_cluster::state::State, id: &str) -> Option<Result<Point, Status>> {
    match state.table::<Points>().get(&String::from(id)) {
        None => Some(Err(no_such_point(id))),
        Some(point) if point.ready || point.failed.is_some() => Some(Ok(point.clone())),
        Some(_) => None,
    }
}

/// The points `request` asks for, in the order the state holds them.
fn listed(state: &virtax_cluster::state::State, request: &ListRequest) -> ListAnswer {
    let points = match &request.of {
        Some(of) => state
            .in_taken_order::<Points>(
                state
                    .table::<Points>()
                    .by_in_order::<ByOf>(of.clone()..=of.clone()),
            )
            .into_iter()
            .filter(|&point| matches(point, request.matching.as_ref()))
            .cloned()
            .collect(),
        None => state
            .taken_order::<Points>()
            .filter(|&point| matches(point, request.matching.as_ref()))
            .cloned()
            .collect(),
    };
    ListAnswer { points }
}

#[cfg(test)]
#[path = "point_tests.rs"]
mod tests;

use crate::answered::Answered;

#[tonic::async_trait]
impl Service for Api {
    async fn get(&self, request: Request<GetRequest>) -> Result<Response<Point>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        got(&self.state(), &request.point).map(crate::answered::answer)
    }

    async fn list(&self, request: Request<ListRequest>) -> Result<Response<ListAnswer>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let ListAnswer { points } = listed(&self.state(), &request);
        Ok(Response::new(ListAnswer {
            points: points.into_iter().map(Answered::answered).collect(),
        }))
    }

    async fn update(&self, request: Request<UpdateRequest>) -> Result<Response<Point>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.propose(Change::UpdatePoint(UpdatePoint {
            point: request.point,
            described: request.described,
        }))
        .await
        .map(crate::answered::answer)
    }

    async fn ready(&self, request: Request<ReadyRequest>) -> Result<Response<Point>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let id = request.into_inner().point;
        self.cluster
            .repository()
            .until(|state| readied(state, &id))
            .await
            .unwrap_or_else(|| Err(Status::unavailable("this node stopped")))
            .map(crate::answered::answer)
    }

    async fn remove(
        &self,
        request: Request<RemoveRequest>,
    ) -> Result<Response<RemoveAnswer>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.propose::<Removed>(Change::RemovePoint(RemovePoint {
            point: request.point,
        }))
        .await
        .map(|removed| {
            Response::new(RemoveAnswer {
                removed: removed.removed,
            })
        })
    }
}
