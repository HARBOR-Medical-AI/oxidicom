use crate::association_error::AssociationError;
use crate::dicomrs_settings::DicomRsSettings;
use crate::enums::AssociationEvent;
use crate::scp::handle_association;
use crate::thread_pool::ThreadPool;
use opentelemetry::trace::{Status, TraceContextExt, Tracer};
use opentelemetry::{Context, KeyValue, global};
use opentelemetry_semantic_conventions as semconv;
use std::collections::HashMap;
use std::net::{Shutdown, SocketAddrV4, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::mpsc::UnboundedSender;

/// Listen for incoming DICOM instances on a TCP port.
///
/// Every TCP connection is handled by [handle_association], which transmits DICOM instance file
/// objects through the given `handler`.
#[allow(clippy::too_many_arguments)]
pub async fn dicom_listener_tcp_loop<F, S>(
    address: SocketAddrV4,
    config: DicomRsSettings,
    mut finite_connections: Option<usize>,
    n_threads: usize,
    max_pdu_length: usize,
    handler: UnboundedSender<AssociationEvent>,
    on_start: Option<F>,
    shutdown: S,
) -> anyhow::Result<()>
where
    F: FnOnce(SocketAddrV4),
    S: Future<Output = ()>,
{
    let listener = TcpListener::bind(address).await?;
    if let Some(f) = on_start {
        f(SocketAddrV4::new(
            *address.ip(),
            listener.local_addr()?.port(),
        ));
    };

    let mut pool = ThreadPool::new(n_threads, "dicom_listener");
    let options = Arc::new(config.into());
    let handler = Arc::new(handler);
    let connections = Arc::new(Mutex::new(HashMap::<_, TcpStream>::new()));
    let tracer = global::tracer(env!("CARGO_PKG_NAME"));
    tokio::pin!(shutdown);
    let mut stopping = false;
    while finite_connections != Some(0) {
        let stream = tokio::select! {
            biased;
            () = &mut shutdown => {
                stopping = true;
                break;
            }
            stream = listener.accept() => stream,
        }
        .and_then(|(stream, _)| stream.into_std())
        .and_then(|stream| {
            stream.set_nonblocking(false)?;
            let control = stream.try_clone()?;
            Ok((stream, control))
        });
        if let Some(remaining) = &mut finite_connections {
            *remaining -= 1;
        }
        tracer.in_span("association", |cx| match stream {
            Ok((scu_stream, control)) => {
                let ulid = ulid::Ulid::new();
                connections.lock().unwrap().insert(ulid, control);
                let connections = Arc::clone(&connections);
                let options = Arc::clone(&options);
                let handler = Arc::clone(&handler);
                pool.execute(move || {
                    let _context_guard = cx.attach();
                    let context = Context::current();
                    let association_attribute = KeyValue::new("association_ulid", ulid.to_string());
                    context.span().set_attribute(association_attribute);
                    if let Ok(address) = scu_stream.peer_addr() {
                        let peer_attributes = vec![
                            KeyValue::new(semconv::trace::CLIENT_ADDRESS, address.ip().to_string()),
                            KeyValue::new(semconv::trace::CLIENT_PORT, address.port() as i64),
                        ];
                        context.span().set_attributes(peer_attributes);
                    }
                    let result =
                        handle_association(scu_stream, &options, max_pdu_length, &handler, ulid);
                    connections.lock().unwrap().remove(&ulid);
                    match result {
                        Ok(..) => {
                            handler
                                .send(AssociationEvent::Finish { ulid, ok: true })
                                .unwrap();
                            context.span().set_status(Status::Ok)
                        }
                        Err(e) => {
                            tracing::error!("{:?}", e);
                            // Failed handshakes never emitted Start.
                            if !matches!(&e, AssociationError::CouldNotEstablish(_)) {
                                handler
                                    .send(AssociationEvent::Finish { ulid, ok: false })
                                    .unwrap();
                            }
                            context.span().set_status(Status::error(e.to_string()))
                        }
                    }
                });
            }
            Err(e) => cx.span().set_status(Status::error(e.to_string())),
        })
    }
    drop(listener);
    let mut workers = tokio::task::spawn_blocking(move || pool.shutdown());
    if stopping {
        // Let existing associations finish. Close stalled sockets after the
        // grace period so an idle peer cannot keep a container running.
        match tokio::time::timeout(Duration::from_secs(5), &mut workers).await {
            Ok(joined) => joined?,
            Err(_) => {
                for stream in connections.lock().unwrap().values() {
                    let _ = stream.shutdown(Shutdown::Both);
                }
                workers.await?;
            }
        }
    } else {
        workers.await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;
    use tokio::sync::{mpsc, oneshot};

    #[tokio::test]
    async fn shutdown_closes_the_listener_and_association_queue() {
        let (ready, started) = oneshot::channel();
        let (stop, shutdown) = oneshot::channel();
        let (handler, mut associations) = mpsc::unbounded_channel();
        let listener = tokio::spawn(dicom_listener_tcp_loop(
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            DicomRsSettings {
                aet: "ChRIS".to_string(),
                strict: false,
                uncompressed_only: true,
                promiscuous: false,
            },
            None,
            1,
            16384,
            handler,
            Some(move |address| ready.send(address).unwrap()),
            async { shutdown.await.unwrap() },
        ));

        let address = started.await.unwrap();
        let peer = tokio::net::TcpStream::connect(address).await.unwrap();
        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(8), listener)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(associations.recv().await.is_none());
        assert!(tokio::net::TcpStream::connect(address).await.is_err());
        drop(peer);
    }
}
