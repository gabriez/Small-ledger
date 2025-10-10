use clap::Parser;
use small_ledger::transaction::Transaction;
use tokio::{io::AsyncWriteExt, net::TcpSocket};
#[derive(Debug, Parser)]
struct Args {
    #[clap(long, short)]
    sender: String,

    #[clap(long, short)]
    receiver: String,

    #[clap(long, short)]
    amount: f64,

    #[clap(long, short, default_value = "127.0.0.1:8000")]
    node_url: String,
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    let mut socket = TcpSocket::new_v4()
        .unwrap()
        .connect(args.node_url.parse().unwrap())
        .await
        .unwrap();
    let tx = Transaction {
        id: rand::random(),
        amount: args.amount,
        sender: args.sender,
        receiver: args.receiver,
    };
    let tx_string = serde_json::to_string(&tx).unwrap();
    socket.write(tx_string.as_bytes()).await.unwrap();
}
