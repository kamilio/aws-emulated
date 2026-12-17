//! Stable replication-group addresses forwarding Redis traffic to current native nodes.
use super::*;
use std::{net::SocketAddr, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::{JoinHandle, JoinSet},
};

pub(super) struct Endpoint {
    targets: watch::Sender<Vec<SocketAddr>>,
    task: JoinHandle<()>,
}
impl Drop for Endpoint {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Endpoint {
    async fn bind(value: &Value) -> Result<Self, Error> {
        let listener = TcpListener::bind(address(value)?)
            .await
            .map_err(runtime::runtime_error)?;
        let (targets, mut selected) = watch::channel::<Vec<SocketAddr>>(vec![]);
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            let mut next = 0usize;
            loop {
                tokio::select! {
                    _=connections.join_next(),if !connections.is_empty()=>{},
                    changed=selected.changed()=>{if changed.is_err(){break;}},
                    accepted=listener.accept()=>{
                        let Ok((mut client,_))=accepted else{break};
                        if client.set_nodelay(true).is_err() { continue; }
                        let target={let current=selected.borrow();if current.is_empty(){None}else{let target=current[next%current.len()];next=next.wrapping_add(1);Some(target)}};
                        if let Some(target)=target {
                            let mut routing=selected.clone();
                            connections.spawn(async move{
                                if let Ok(Ok(mut upstream))=tokio::time::timeout(Duration::from_secs(2),TcpStream::connect(target)).await{
                                    if upstream.set_nodelay(true).is_err(){return;}
                                    let transfer=tokio::io::copy_bidirectional(&mut client,&mut upstream);
                                    tokio::pin!(transfer);
                                    loop {
                                        // Adding readers must not interrupt subscriptions or blocked stream reads.
                                        if !routing.borrow_and_update().contains(&target) { break; }
                                        tokio::select! {
                                            _=&mut transfer=>break,
                                            changed=routing.changed()=>{if changed.is_err(){break;}}
                                        }
                                    }
                                }
                            });
                        }
                    }
                }
            }
        });
        Ok(Self { targets, task })
    }
    fn update(&self, targets: Vec<SocketAddr>) {
        if *self.targets.borrow() != targets {
            self.targets.send_replace(targets);
        }
    }
}
pub(super) struct Endpoints {
    primary: Endpoint,
    reader: Endpoint,
}
impl Endpoints {
    pub async fn bind(group: &Value) -> Result<Self, Error> {
        Ok(Self {
            primary: Endpoint::bind(&group["NodeGroups"][0]["PrimaryEndpoint"]).await?,
            reader: Endpoint::bind(&group["NodeGroups"][0]["ReaderEndpoint"]).await?,
        })
    }
    pub fn update(&self, primary: Vec<SocketAddr>, readers: Vec<SocketAddr>) {
        self.primary.update(primary);
        self.reader.update(readers);
    }
    pub fn close_connections(&self) {
        self.update(vec![], vec![]);
    }
}
pub(super) fn address(endpoint: &Value) -> Result<SocketAddr, Error> {
    let host = required(endpoint, "Address")?
        .parse::<std::net::IpAddr>()
        .map_err(|_| Error::internal("Invalid saved cache endpoint address"))?;
    let port = endpoint["Port"]
        .as_u64()
        .and_then(|v| u16::try_from(v).ok())
        .ok_or_else(|| Error::internal("Invalid saved cache endpoint port"))?;
    Ok(SocketAddr::new(host, port))
}
