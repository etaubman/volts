//! Fenced sidecar protocol for private, single-task local streams.
pub mod rpc {
    tonic::include_proto!("volts.connect.worker.v1");
}

mod task;
pub use task::{Session, Task, MAX_BYTES};

use rpc::{
    supervisor_server::{Supervisor, SupervisorServer},
    Envelope,
};
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::UnixListener,
    sync::{mpsc, Semaphore},
    time::timeout,
};
use tokio_stream::wrappers::{ReceiverStream, UnixListenerStream};
use tonic::{
    transport::{server::UdsConnectInfo, Server},
    Request, Response, Status, Streaming,
};

struct Service {
    task: Arc<Mutex<Task>>,
    uid: u32,
    streams: Arc<Semaphore>,
}
#[tonic::async_trait]
impl Supervisor for Service {
    type RunStream = ReceiverStream<Result<Envelope, Status>>;
    async fn run(
        &self,
        req: Request<Streaming<Envelope>>,
    ) -> Result<Response<Self::RunStream>, Status> {
        let uid = req
            .extensions()
            .get::<UdsConnectInfo>()
            .and_then(|info| info.peer_cred.as_ref())
            .map(|cred| cred.uid());
        if uid != Some(self.uid) {
            return Err(Status::permission_denied("private peer required"));
        }
        let permit = self
            .streams
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("task busy"))?;
        let mut input = req.into_inner();
        let task = self.task.clone();
        let (tx, rx) = mpsc::channel(2);
        tokio::spawn(async move {
            let _permit = permit;
            let mut session: Option<Session> = None;
            while let Ok(Ok(Some(frame))) = timeout(Duration::from_secs(10), input.message()).await
            {
                let reply = match task.lock() {
                    Err(_) => Err(Box::new(Status::internal("task unavailable"))),
                    Ok(mut task) => match &mut session {
                        Some(session) => task.receive(session, frame),
                        None => task.hello(frame).map(|(s, reply)| {
                            session = Some(s);
                            reply
                        }),
                    },
                };
                let reply = reply.map_err(|status| *status);
                let done = reply.is_err() || session.as_ref().is_some_and(Session::closed);
                if !matches!(
                    timeout(Duration::from_secs(10), tx.send(reply)).await,
                    Ok(Ok(()))
                ) || done
                {
                    break;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

/// The caller owns a dedicated 0700 directory and a single fenced task.
pub async fn serve(socket: &Path, uid: u32, task: Task) -> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::MetadataExt;
    let dir = socket.parent().ok_or("private directory required")?;
    let meta = std::fs::symlink_metadata(dir)?;
    if !meta.is_dir() || meta.mode() & 0o777 != 0o700 || meta.uid() != uid {
        return Err("socket owner or mode mismatch".into());
    }
    let listener = UnixListener::bind(socket)?;
    let service = SupervisorServer::new(Service {
        uid,
        task: Arc::new(Mutex::new(task)),
        streams: Arc::new(Semaphore::new(1)),
    })
    .max_decoding_message_size(MAX_BYTES + 1024)
    .max_encoding_message_size(MAX_BYTES + 1024);
    Server::builder()
        .max_concurrent_streams(1)
        .add_service(service)
        .serve_with_incoming(UnixListenerStream::new(listener))
        .await?;
    Ok(())
}
