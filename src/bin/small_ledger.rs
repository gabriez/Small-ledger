use {
    clap::Parser,
    small_ledger::{
        ledger::{Ledger, SharedLedger, auto_mine},
        transaction::{Broadcaster, manage_transactions},
    },
    std::{collections::HashMap, hash::Hash, net::SocketAddr, sync::Arc},
    tokio::{self, task::JoinSet},
};

#[derive(Debug, clap::Parser)]
struct Args {
    #[clap(long, short, default_value = "127.0.0.1:8000")]
    pub rpc_url: String,
    #[clap(long, short, default_value = "127.0.0.1:8001")]
    pub node_url: String,
    #[clap(long, short, default_value = "127.0.0.1:8002,127.0.0.1:8003", value_parser=parse_peers)]
    pub peers: Vec<SocketAddr>,
    #[clap(long, short, default_value = "ledger.json")]
    pub ledger_path: String,
}

fn parse_peers(peers: &str) -> Result<Vec<SocketAddr>, String> {
    let sockets: Vec<SocketAddr> = peers
        .split(',')
        .map(|s| {
            s.parse()
                .map_err(|e: std::net::AddrParseError| e.to_string())
        })
        .collect::<Result<_, _>>()?;
    Ok(sockets)
}

#[tokio::main]
async fn main() {
    let cache = HashMap::new();
    while let Some(val) = cache.iter().next() {}
    let args = Args::parse();
    println!("Starting node with args: {:?}", args);
    let (block_sender, block_receiver) = tokio::sync::mpsc::channel(100);
    let (broadcast_block_sender, broadcast_block_receiver) = tokio::sync::broadcast::channel(100);
    let (tx_sender, tx_receiver) = tokio::sync::mpsc::channel(100);

    let mut broadcaster = Broadcaster::new(
        args.peers,
        block_sender,
        broadcast_block_receiver,
        args.node_url.parse().unwrap(),
    );
    let ledger = Ledger::new(args.ledger_path, broadcast_block_sender);
    let shared_ledger: SharedLedger = Arc::new(tokio::sync::Mutex::new(ledger));

    let mut tasks = JoinSet::new();

    tasks.spawn(auto_mine(
        shared_ledger.clone(),
        tx_receiver,
        block_receiver,
    ));
    tasks.spawn(manage_transactions(args.rpc_url, tx_sender));
    tasks.spawn(async move { broadcaster.start_server().await });

    while (tasks.join_next().await).is_some() {}
}
