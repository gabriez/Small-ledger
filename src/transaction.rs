use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc::Sender,
    task::JoinSet,
};

use crate::ledger::Block;
#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct Transaction {
    pub id: u32,
    pub amount: f64,
    pub sender: String,
    pub receiver: String,
}

pub async fn manage_transactions(
    addr: impl AsRef<str>,
    sender: tokio::sync::mpsc::Sender<Transaction>,
) {
    let listener = TcpListener::bind(addr.as_ref()).await.unwrap();

    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let sender = sender.clone();
        tokio::spawn(async move {
            let mut buf = vec![0; 1024];
            match stream.readable().await {
                Ok(_) => match stream.try_read(&mut buf) {
                    Ok(n) if n == 0 => return,
                    Ok(n) => {
                        let tx: Transaction = serde_json::from_slice(&buf[..n]).unwrap();
                        println!("Received transaction: {:?}", tx);
                        sender.send(tx).await.unwrap();
                    }
                    Err(e) => eprintln!("Failed to read from socket: {:?}", e),
                },
                Err(e) => eprintln!("Socket not readable: {:?}", e),
            }
        });
    }
}

pub struct Broadcaster {
    node_addr: SocketAddr,
    peers: Vec<SocketAddr>,
    block_sender: tokio::sync::mpsc::Sender<Block>,
    broadcast_blocks_receiver: tokio::sync::broadcast::Receiver<Block>,
}

impl Broadcaster {
    pub fn new(
        peers: Vec<SocketAddr>,
        block_sender: tokio::sync::mpsc::Sender<Block>,
        broadcast_blocks_receiver: tokio::sync::broadcast::Receiver<Block>,
        node_addr: SocketAddr,
    ) -> Self {
        Broadcaster {
            peers,
            block_sender,
            node_addr,
            broadcast_blocks_receiver,
        }
    }

    pub async fn start_server(&mut self) {
        let tcp_listener = TcpListener::bind(self.node_addr).await.unwrap();
        let mut connections = JoinSet::new();
        let handle_connection =
            |stream: TcpStream,
             block_sender: Sender<Block>,
             mut broadcast_block_receiver: tokio::sync::broadcast::Receiver<Block>| async move {
                let mut buf = vec![0; 1024];
                tokio::select! {
                    Ok(block) = broadcast_block_receiver.recv() => {
                        let serialized = serde_json::to_string(&block).unwrap();
                        if let Err(e) = stream.writable().await {
                            eprintln!("Socket not writable: {:?}", e);
                            return;
                        }
                        if let Err(e) = stream.try_write(serialized.as_bytes()) {
                            eprintln!("Failed to write to socket: {:?}", e);
                        } else {
                            println!("Broadcasted block: {:?}", block);
                        }
                    }
                    ready = stream.readable() => {
                            match ready {
                                Ok(_) => match stream.try_read(&mut buf) {
                                Ok(n) if n == 0 => return,
                                Ok(n) => {
                                    let tx: Block = serde_json::from_slice(&buf[..n]).unwrap();
                                    println!("Received block: {:?}", tx);
                                    block_sender.send(tx).await.unwrap();
                                }
                                Err(e) => eprintln!("Failed to read from socket: {:?}", e),
                            },
                                Err(e) => eprintln!("Socket not readable: {:?}", e),
                        }
                    }
                }
            };

        // We try to connect to our peers first
        for peer in &self.peers {
            if let Ok(stream) = tokio::net::TcpStream::connect(peer).await {
                connections.spawn(handle_connection(
                    stream,
                    self.block_sender.clone(),
                    self.broadcast_blocks_receiver.resubscribe(),
                ));
            } else {
                eprintln!("Could not connect to peer {}", peer);
            }
        }

        // Then we start to listen so we can accept incoming connections

        loop {
            let (stream, peer) = tcp_listener.accept().await.unwrap();
            println!("Accepted connection from {}", peer);
            let block_sender = self.block_sender.clone();
            connections.spawn(handle_connection(
                stream,
                block_sender,
                self.broadcast_blocks_receiver.resubscribe(),
            ));
        }
    }
}
