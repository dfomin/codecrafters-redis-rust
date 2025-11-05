use std::{
    collections::{HashMap, VecDeque},
    time::{Duration, SystemTime},
};

use tokio::{
    sync::{
        mpsc,
        oneshot::{self, Sender},
    },
    time,
};

use crate::{
    redis_types::RedisType,
    request::Request,
    resp_types::{Array, BulkString, Integer, RespType},
    response::Response,
};

pub struct KVStoreData {
    data: RedisType,
    expire: Option<SystemTime>,
}

pub struct KVStore {
    store: HashMap<String, KVStoreData>,
    blpop_queue: HashMap<String, VecDeque<oneshot::Sender<String>>>,
    pub tx: mpsc::Sender<(Request, oneshot::Sender<Response>)>,
    rx: mpsc::Receiver<(Request, oneshot::Sender<Response>)>,
}

impl KVStore {
    pub fn new() -> Self {
        let (tx, rx) = mpsc::channel(128);
        Self {
            store: HashMap::new(),
            blpop_queue: HashMap::new(),
            tx,
            rx,
        }
    }

    pub async fn process(&mut self) {
        while let Some((request, sender)) = self.rx.recv().await {
            match self.process_request(request, sender).await {
                Ok(Some(key)) => self.check_blocking_clients(&key),
                Err(_) => panic!("Unexpected error"),
                _ => (),
            }
        }
    }

    async fn process_request(
        &mut self,
        request: Request,
        sender: Sender<Response>,
    ) -> Result<Option<String>, Response> {
        let mut new_queue_key: Option<String> = None;
        match request {
            Request::Set(key, value, expire) => {
                self.set(&key, &value, expire);
                sender.send(Response::Set)?
            }
            Request::Get(key) => {
                let value = self.get(&key);
                sender.send(Response::Get(BulkString(value)))?
            }
            Request::Rpush(key, values) => {
                let value = self.rpush(&key, &values);
                new_queue_key = Some(key.clone());
                sender.send(Response::Rpush(Integer(value)))?
            }
            Request::Lpush(key, values) => {
                let value = self.lpush(&key, &values);
                new_queue_key = Some(key.clone());
                sender.send(Response::Lpush(Integer(value)))?
            }
            Request::Lrange(key, start, end) => {
                let values = self.lrange(&key, start, end);
                sender.send(Response::Lrange(Array(Some(
                    values.into_iter().map(|x| RespType::bulk(x)).collect(),
                ))))?
            }
            Request::Llen(key) => {
                let value = self.llen(&key);
                sender.send(Response::Llen(Integer(value)))?
            }
            Request::Lpop(key, count) => {
                if let Some(count) = count {
                    let array = self.lpop_many(&key, count);
                    let response = Response::Lpop(RespType::array(
                        array.into_iter().map(|str| RespType::bulk(str)).collect(),
                    ));
                    sender.send(response)?
                } else {
                    let value = self.lpop(&key);
                    sender.send(Response::Lpop(RespType::BulkString(BulkString(value))))?
                }
            }
            Request::Blpop(key, timeout) => {
                if let Some(value) = self.lpop(&key) {
                    sender.send(Response::Blpop(RespType::bulk(value)))?
                } else {
                    let (blpop_tx, blpop_rx) = oneshot::channel();

                    self.blpop_queue
                        .entry(key.clone())
                        .or_default()
                        .push_back(blpop_tx);

                    tokio::spawn(async move {
                        if let Some(timeout) = timeout {
                            match time::timeout(
                                Duration::from_millis((timeout * 1000.0) as u64),
                                blpop_rx,
                            )
                            .await
                            {
                                Ok(Ok(element)) => {
                                    let bulk_key = RespType::bulk(key);
                                    let bulk_value = RespType::bulk(element);
                                    _ = sender.send(Response::Blpop(RespType::array(vec![
                                        bulk_key, bulk_value,
                                    ])));
                                }
                                Err(_) => {
                                    _ = sender.send(Response::Blpop(RespType::Array(Array(None))));
                                }
                                _ => {
                                    _ = sender.send(Response::Blpop(RespType::Array(Array(None))));
                                }
                            }
                        } else {
                            if let Ok(element) = blpop_rx.await {
                                let bulk_key = RespType::bulk(key);
                                let bulk_value = RespType::bulk(element);
                                _ = sender.send(Response::Blpop(RespType::array(vec![
                                    bulk_key, bulk_value,
                                ])));
                            }
                        }
                    });
                }
            }
            Request::Incr(key) => {
                if let Some(value) = self.incr(&key) {
                    sender.send(Response::Incr(RespType::int(value)))?
                } else {
                    sender.send(Response::Incr(RespType::error(
                        "ERR value is not an integer or out of range",
                    )))?
                }
            }
            _ => panic!("Unexpected request for kvstore {:?}", request),
        }
        Ok(new_queue_key)
    }

    fn check_blocking_clients(&mut self, key: &str) {
        loop {
            let tx = {
                let Some(queue) = self.blpop_queue.get_mut(key) else {
                    break;
                };

                queue.pop_front()
            };

            if let Some(tx) = tx {
                if let Some(value) = self.lpop(key) {
                    if let Err(_) = tx.send(value.clone()) {
                        self.lpush(key, &[value]);
                    }
                } else {
                    self.blpop_queue
                        .entry(key.to_string())
                        .or_default()
                        .push_front(tx);
                    break;
                }
            } else {
                break;
            }
        }
    }

    fn set(&mut self, key: &str, value: &str, expire: Option<SystemTime>) {
        let data = KVStoreData {
            data: RedisType::String(value.to_string()),
            expire,
        };
        self.store.insert(key.to_string(), data);
    }

    pub fn get(&mut self, key: &str) -> Option<String> {
        match self.store.get(key) {
            Some(KVStoreData {
                data: RedisType::String(data),
                expire: Some(expire),
            }) if *expire > SystemTime::now() => Some(data.clone()),

            Some(KVStoreData {
                expire: Some(_), ..
            }) => {
                self.store.remove(key);
                None
            }

            Some(KVStoreData {
                data: RedisType::String(data),
                ..
            }) => Some(data.clone()),

            _ => None,
        }
    }

    fn rpush(&mut self, key: &str, values: &[String]) -> i64 {
        if let Some(KVStoreData {
            data: RedisType::List(list),
            ..
        }) = self.store.get_mut(key)
        {
            let result = list.len() + values.len();
            for value in values {
                list.push_back(value.to_string());
            }
            result as i64
        } else {
            let size = values.len() as i64;
            let mut list = VecDeque::new();
            for value in values.into_iter() {
                list.push_back(value.to_string());
            }
            let new_list = KVStoreData {
                data: RedisType::List(list),
                expire: None,
            };
            self.store.insert(key.to_string(), new_list);
            size
        }
    }

    fn lpush(&mut self, key: &str, values: &[String]) -> i64 {
        if let Some(KVStoreData {
            data: RedisType::List(list),
            ..
        }) = self.store.get_mut(key)
        {
            let result = list.len() + values.len();
            for value in values {
                list.push_front(value.to_string());
            }
            result as i64
        } else {
            let size = values.len() as i64;
            let mut list = VecDeque::new();
            for value in values.into_iter() {
                list.push_front(value.to_string());
            }
            let new_list = KVStoreData {
                data: RedisType::List(list),
                expire: None,
            };
            self.store.insert(key.to_string(), new_list);
            size as i64
        }
    }

    fn lrange(&self, key: &str, start: i64, end: i64) -> Vec<String> {
        if let Some(KVStoreData {
            data: RedisType::List(list),
            ..
        }) = self.store.get(key)
        {
            if start >= list.len() as i64 {
                Vec::new()
            } else {
                let start = if start >= 0 {
                    start
                } else {
                    (list.len() as i64 + start).max(0)
                } as usize;

                let end = if end >= 0 {
                    end.min(list.len() as i64 - 1)
                } else {
                    (list.len() as i64 + end).max(0)
                } as usize;

                if start > end {
                    Vec::new()
                } else {
                    list.range(start..=end).cloned().collect()
                }
            }
        } else {
            Vec::new()
        }
    }

    fn llen(&self, key: &str) -> i64 {
        if let Some(KVStoreData {
            data: RedisType::List(list),
            ..
        }) = self.store.get(key)
        {
            list.len() as i64
        } else {
            0
        }
    }

    fn lpop(&mut self, key: &str) -> Option<String> {
        if let Some(KVStoreData {
            data: RedisType::List(list),
            ..
        }) = self.store.get_mut(key)
        {
            list.pop_front()
        } else {
            None
        }
    }

    fn lpop_many(&mut self, key: &str, count: i64) -> Vec<String> {
        if let Some(KVStoreData {
            data: RedisType::List(list),
            ..
        }) = self.store.get_mut(key)
        {
            let mut result = Vec::new();
            for _ in 0..count {
                if let Some(value) = list.pop_front() {
                    result.push(value.to_string());
                } else {
                    break;
                }
            }
            result
        } else {
            Vec::new()
        }
    }

    fn incr(&mut self, key: &str) -> Option<i64> {
        let entry = self.store.entry(key.to_string()).or_insert(KVStoreData {
            data: RedisType::String("0".to_string()),
            expire: None,
        });
        let number = match &entry.data {
            RedisType::String(s) => s.parse::<i64>().ok()?,
            _ => return None,
        };
        entry.data = RedisType::String(format!("{}", number + 1));
        Some(number + 1)
    }
}
