use bytes::{Bytes, BytesMut};
use kafka_protocol::{
    messages::{
        ApiKey, CreateTopicsRequest, RequestHeader,
        create_topics_request::CreatableReplicaAssignment,
    },
    protocol::{Decodable, Encodable},
};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream, tcp::OwnedWriteHalf},
    task::JoinSet,
};

pub mod iam;
mod sasl;

const MAX_FRAME: usize = 100 * 1024 * 1024;

pub async fn serve(
    listener: TcpListener,
    backend: u16,
    broker_count: Arc<AtomicUsize>,
    tls: Option<tokio_rustls::TlsAcceptor>,
    iam: Option<iam::Iam>,
) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted=listener.accept()=>{
                match accepted {
                    Ok((client,_))=>{
                        let tls=tls.clone();
                        let iam=iam.clone();
                        let broker_count=Arc::clone(&broker_count);
                        connections.spawn(async move {
                            let result=if let Some(tls)=tls {
                                match tokio::time::timeout(std::time::Duration::from_secs(5),tls.accept(client)).await {
                                    Ok(Ok(client))=>connect(client,backend,broker_count,iam).await,
                                    Ok(Err(error))=>Err(error),
                                    Err(_)=>Err(io::Error::new(io::ErrorKind::TimedOut,"Kafka TLS handshake timed out")),
                                }
                            } else {connect(client,backend,broker_count,iam).await};
                            if let Err(error)=result {tracing::debug!(%error,"Kafka connection closed");}
                        });
                    },
                    Err(error)=>{ tracing::error!(%error,"Kafka listener failed");return; }
                }
            }
            _=connections.join_next(),if !connections.is_empty()=>{},
        }
    }
}

async fn connect(
    client: impl AsyncRead + AsyncWrite + Unpin,
    backend: u16,
    broker_count: Arc<AtomicUsize>,
    iam: Option<iam::Iam>,
) -> io::Result<()> {
    let server = TcpStream::connect(("127.0.0.1", backend)).await?;
    let authenticated = iam.is_some();
    let (client_read, client_write) = tokio::io::split(client);
    let client_write = tokio::sync::Mutex::new(client_write);
    let (mut server_read, server_write) = server.into_split();
    tokio::try_join!(
        forward(client_read, server_write, &client_write, broker_count, iam),
        async {
            if !authenticated {
                let mut client_write = client_write.lock().await;
                tokio::io::copy(&mut server_read, &mut *client_write).await?;
                return client_write.shutdown().await;
            }
            loop {
                let frame = read_frame(&mut server_read).await?;
                write_frame(&mut *client_write.lock().await, &frame).await?;
            }
        }
    )?;
    Ok(())
}

async fn forward(
    mut source: impl AsyncRead + Unpin,
    mut target: OwnedWriteHalf,
    client: &tokio::sync::Mutex<impl AsyncWrite + Unpin>,
    broker_count: Arc<AtomicUsize>,
    iam: Option<iam::Iam>,
) -> io::Result<()> {
    let mut authentication = iam.map(sasl::Authentication::new);
    loop {
        let frame = if let Some(auth) = &authentication {
            tokio::time::timeout_at(auth.deadline(), read_frame(&mut source))
                .await
                .map_err(|_| iam::denied())?
        } else {
            read_frame(&mut source).await
        };
        let frame = match frame {
            Ok(frame) => frame,
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                return target.shutdown().await;
            }
            Err(error) => return Err(error),
        };
        if let Some(auth) = &mut authentication {
            match tokio::time::timeout_at(auth.deadline(), auth.handle(&frame))
                .await
                .map_err(|_| iam::denied())??
            {
                sasl::Frame::Forward => {}
                sasl::Frame::Reply(bytes) => {
                    write_frame(&mut *client.lock().await, &bytes).await?;
                    continue;
                }
                sasl::Frame::Reject(bytes) => {
                    write_frame(&mut *client.lock().await, &bytes).await?;
                    return Err(iam::denied());
                }
            }
        }
        if frame.len() < 4 {
            return Err(invalid("Invalid Kafka frame"));
        }
        let frame = replica_assignments(frame, broker_count.load(Ordering::Relaxed))?;
        write_frame(&mut target, &frame).await?;
    }
}

async fn read_frame(source: &mut (impl AsyncRead + Unpin)) -> io::Result<Bytes> {
    let size = source.read_i32().await?;
    if size < 0 || size as usize > MAX_FRAME {
        return Err(invalid("Invalid Kafka frame size"));
    }
    let mut frame = vec![0; size as usize];
    source.read_exact(&mut frame).await?;
    Ok(Bytes::from(frame))
}

async fn write_frame(target: &mut (impl AsyncWrite + Unpin), frame: &[u8]) -> io::Result<()> {
    if frame.len() > MAX_FRAME {
        return Err(invalid("Kafka frame exceeds the broker limit"));
    }
    target.write_i32(frame.len() as i32).await?;
    target.write_all(frame).await
}

fn replica_assignments(frame: Bytes, broker_count: usize) -> io::Result<Bytes> {
    if i16::from_be_bytes([frame[0], frame[1]]) != ApiKey::CreateTopics as i16 {
        return Ok(frame);
    }
    let version = i16::from_be_bytes([frame[2], frame[3]]);
    if !(2..=7).contains(&version) {
        return Ok(frame);
    }
    let mut body = frame.clone();
    let header_version = ApiKey::CreateTopics.request_header_version(version);
    let header =
        RequestHeader::decode(&mut body, header_version).map_err(|e| invalid(e.to_string()))?;
    let mut request =
        CreateTopicsRequest::decode(&mut body, version).map_err(|e| invalid(e.to_string()))?;
    let mut changed = false;
    for topic in &mut request.topics {
        let replicas = topic.replication_factor;
        if replicas <= 0
            || replicas % 2 != 0
            || replicas as usize > broker_count
            || topic.num_partitions <= 0
            || !topic.assignments.is_empty()
        {
            continue;
        }
        let expanded = topic.num_partitions as usize * (replicas as usize * 4 + 16);
        if expanded > MAX_FRAME {
            return Err(invalid(
                "Replica assignment exceeds the broker request limit",
            ));
        }
        // Redpanda accepts even replica counts through explicit assignments. Kafka's
        // automatic form allows the same counts, so supply the equivalent placement.
        topic.assignments = (0..topic.num_partitions)
            .map(|partition| {
                CreatableReplicaAssignment::default()
                    .with_partition_index(partition)
                    .with_broker_ids(
                        (0..replicas)
                            .map(|replica| {
                                (((partition as usize + replica as usize) % broker_count) as i32)
                                    .into()
                            })
                            .collect(),
                    )
            })
            .collect();
        topic.num_partitions = -1;
        topic.replication_factor = -1;
        changed = true;
    }
    if !changed {
        return Ok(frame);
    }
    let mut encoded = BytesMut::new();
    header
        .encode(&mut encoded, header_version)
        .map_err(|e| invalid(e.to_string()))?;
    request
        .encode(&mut encoded, version)
        .map_err(|e| invalid(e.to_string()))?;
    Ok(encoded.freeze())
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}
