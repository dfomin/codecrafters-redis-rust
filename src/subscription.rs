use std::collections::{HashMap, HashSet};

use tokio::sync::{broadcast, mpsc, oneshot};
use uuid::Uuid;

use crate::{request::Request, resp_types::RespType, response::Message};

pub struct Subscription {
    channels: HashMap<String, broadcast::Sender<String>>,
    clients: HashMap<Uuid, HashSet<String>>,
    pub tx: mpsc::Sender<(
        Request,
        oneshot::Sender<Message>,
        mpsc::Sender<Vec<u8>>,
        Uuid,
    )>,
    rx: mpsc::Receiver<(
        Request,
        oneshot::Sender<Message>,
        mpsc::Sender<Vec<u8>>,
        Uuid,
    )>,
}

impl Subscription {
    pub fn new() -> Self {
        let (tx, rx) = mpsc::channel(128);
        Self {
            channels: HashMap::new(),
            clients: HashMap::new(),
            tx,
            rx,
        }
    }

    pub async fn process(&mut self) {
        while let Some((request, sender, write_tx, client_id)) = self.rx.recv().await {
            match request {
                Request::Subscribe(channel) => {
                    let result = self.subscribe(&channel, write_tx, client_id);
                    _ = sender.send(
                        RespType::array(vec![
                            RespType::bulk("subscribe"),
                            RespType::bulk(channel),
                            RespType::int(result),
                        ])
                        .into(),
                    );
                }
                Request::Publish(channel, message) => {
                    let result = self.publish(channel, message);
                    sender.send(RespType::int(result).into()).unwrap();
                }
                _ => panic!("Unexpected request for subscription {:?}", request),
            }
        }
    }

    fn subscribe(
        &mut self,
        channel: &str,
        write_tx: mpsc::Sender<Vec<u8>>,
        client_id: Uuid,
    ) -> i64 {
        let entry = self
            .channels
            .entry(channel.to_string())
            .or_insert(broadcast::channel(1024).0);
        let mut rx = entry.subscribe();
        {
            let channel = channel.to_string();
            tokio::spawn(async move {
                while let Ok(message) = rx.recv().await {
                    let bytes = RespType::array(vec![
                        RespType::bulk("message"),
                        RespType::bulk(channel.clone()),
                        RespType::bulk(message),
                    ])
                    .to_bytes();
                    _ = write_tx.send(bytes.to_vec()).await;
                }
            });
        }
        self.clients
            .entry(client_id)
            .or_default()
            .insert(channel.to_string());
        self.clients.get(&client_id).unwrap().len() as i64
    }

    fn publish(&self, channel: String, message: String) -> i64 {
        if let Some(broadcaster) = self.channels.get(&channel) {
            broadcaster.send(message).unwrap();
            broadcaster.receiver_count() as i64
        } else {
            0
        }
    }
}
