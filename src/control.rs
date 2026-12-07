use std::{net::SocketAddr, sync::Arc, time::Duration};

use anyhow::Result;
use tonic::{
    Request, Response, Status,
    transport::{Channel, Endpoint},
};

use crate::{
    rpc::{self, relay_control_client::RelayControlClient, relay_control_server::RelayControl},
    state::{MoveError, Registry},
};

/// Enough for the bounded session table at the largest permitted name lengths.
pub const MAX_TELEMETRY_BYTES: usize = 32 * 1024 * 1024;

pub fn client(address: SocketAddr) -> Result<RelayControlClient<Channel>> {
    let channel = Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(5))
        .connect_lazy();
    Ok(RelayControlClient::new(channel).max_decoding_message_size(MAX_TELEMETRY_BYTES))
}

pub struct Control(pub Arc<Registry>);

#[tonic::async_trait]
impl RelayControl for Control {
    async fn snapshot(&self, _: Request<rpc::Empty>) -> Result<Response<rpc::Telemetry>, Status> {
        Ok(Response::new(self.0.snapshot()))
    }

    async fn r#move(
        &self,
        req: Request<rpc::MoveCommand>,
    ) -> Result<Response<rpc::MoveReply>, Status> {
        move_reply(self.0.queue_move(req.get_ref()))
    }

    async fn exchange(
        &self,
        req: Request<rpc::ExchangeCommand>,
    ) -> Result<Response<rpc::MoveReply>, Status> {
        move_reply(self.0.queue_exchange(req.get_ref()))
    }
}

fn move_reply(result: Result<&str, MoveError>) -> Result<Response<rpc::MoveReply>, Status> {
    let outcome = result.map_err(|e| match e {
        MoveError::InvalidExchange => {
            Status::invalid_argument("exchange requires two distinct reciprocal routes")
        }
        MoveError::UnknownSession => Status::not_found("session no longer exists"),
        MoveError::UnknownPool => Status::invalid_argument("unknown destination pool"),
        MoveError::Stale => {
            Status::failed_precondition("session is offline or route epoch changed")
        }
        MoveError::Busy => Status::aborted("session already has a pending move"),
        MoveError::Unavailable => Status::failed_precondition("destination circuit is unavailable"),
        MoveError::NativeChannel => Status::failed_precondition(
            "native SV2 channels require a fresh connection to change pools",
        ),
    })?;
    Ok(Response::new(rpc::MoveReply {
        outcome: outcome.to_owned(),
    }))
}
