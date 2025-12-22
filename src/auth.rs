use std::collections::{HashMap, HashSet};

use tokio::sync::{mpsc, oneshot};

use crate::{request::Request, resp_types::RespType, response::Message, utils::sha256};

#[derive(Default)]
struct UserFlags {
    passwords: HashSet<String>,
}

pub enum AuthRequest {
    NormalRequest(Request, oneshot::Sender<Message>),
    AuthRequest(Request, oneshot::Sender<bool>),
}

pub struct Auth {
    users: HashMap<String, UserFlags>,
    pub tx: mpsc::Sender<AuthRequest>,
    rx: mpsc::Receiver<AuthRequest>,
}

impl Auth {
    pub fn new() -> Self {
        let mut users = HashMap::new();
        users.insert("default".to_string(), UserFlags::default());
        let (tx, rx) = mpsc::channel(128);
        Self { users, tx, rx }
    }

    pub async fn process(&mut self) {
        while let Some(auth_request) = self.rx.recv().await {
            match auth_request {
                AuthRequest::NormalRequest(request, sender) => match request {
                    Request::Getuser(name) => {
                        let passwords = self
                            .users
                            .get(&name)
                            .map(|flags| flags.passwords.iter().cloned().collect::<Vec<String>>())
                            .unwrap_or_default();
                        sender
                            .send(
                                RespType::array(vec![
                                    RespType::bulk("flags"),
                                    RespType::array(if passwords.is_empty() {
                                        vec![RespType::bulk("nopass")]
                                    } else {
                                        vec![]
                                    }),
                                    RespType::bulk("passwords"),
                                    RespType::array(
                                        passwords.into_iter().map(|p| RespType::bulk(p)).collect(),
                                    ),
                                ])
                                .into(),
                            )
                            .unwrap();
                    }
                    Request::Setuser(name, command) => {
                        if let Some(user_flags) = self.users.get_mut(&name) {
                            if !command.is_empty() && command.as_bytes()[0] == b'>' {
                                user_flags
                                    .passwords
                                    .insert(sha256(&command.chars().skip(1).collect::<String>()));
                                sender.send(RespType::simple("OK").into()).unwrap();
                                continue;
                            }
                        }
                        sender
                            .send(
                                RespType::error("ERR unsopported command or user not found").into(),
                            )
                            .unwrap();
                    }
                    _ => panic!("Unexpected"),
                },
                AuthRequest::AuthRequest(request, sender) => {
                    if let Request::Auth(name, password) = request {
                        let hash = sha256(&password);
                        if let Some(user_flags) = self.users.get(&name) {
                            if user_flags.passwords.is_empty()
                                || user_flags.passwords.contains(&hash)
                            {
                                sender.send(true).unwrap();
                                continue;
                            }
                        }
                        sender.send(false).unwrap();
                    } else {
                        panic!("Unexpected");
                    }
                }
            }
        }
    }
}
