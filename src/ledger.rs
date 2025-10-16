use std::{path::PathBuf, sync::Arc};

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::transaction::Transaction;

const MAX_TRANSACTIONS_PER_BLOCK: usize = 5;

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct Block {
    pub id: u32,
    pub transactions: Vec<Transaction>,
}

#[derive(Debug)]
pub struct Ledger {
    pub blocks: Vec<Block>,
    pub ledger_path: PathBuf,
    pub block_broadcaster: tokio::sync::broadcast::Sender<Block>,
}

impl Ledger {
    pub fn new(
        path: impl AsRef<str>,
        block_broadcaster: tokio::sync::broadcast::Sender<Block>,
    ) -> Self {
        Ledger {
            blocks: Vec::new(),
            ledger_path: PathBuf::from(path.as_ref()),
            block_broadcaster,
        }
    }

    fn add_block(&mut self, block: Block) {
        let cloned_block = block.clone();
        self.blocks.push(block);
        let broadcaster = self.block_broadcaster.clone();
        broadcaster.send(cloned_block).unwrap();
    }

    pub fn get_blocks(&self) -> &Vec<Block> {
        &self.blocks
    }

    pub fn get_last_block(&self) -> Option<&Block> {
        self.blocks.last()
    }

    pub fn mine_block(&mut self, transactions: Vec<Transaction>) {
        let block_id = self.blocks.len() as u32 + 1;
        let new_block = Block {
            id: block_id,
            transactions,
        };

        println!("Mined new block: {:?}", new_block);

        self.add_block(new_block);
    }

    pub async fn save_to_file(&self) -> std::io::Result<()> {
        let serialized = serde_json::to_string_pretty(&self.blocks).unwrap();
        tokio::fs::write(&self.ledger_path, serialized).await
    }

    pub async fn load_from_file(
        path: impl AsRef<str>,
        block_broadcaster: tokio::sync::broadcast::Sender<Block>,
    ) -> std::io::Result<Self> {
        let data = tokio::fs::read_to_string(path.as_ref()).await?;
        let blocks: Vec<Block> = serde_json::from_str(&data).unwrap_or_default();
        Ok(Ledger {
            blocks,
            ledger_path: PathBuf::from(path.as_ref()),
            block_broadcaster,
        })
    }
}

pub type SharedLedger = Arc<Mutex<Ledger>>;

pub async fn auto_mine(
    shared_ledger: SharedLedger,
    mut receiver: tokio::sync::mpsc::Receiver<Transaction>,
    mut block_receiver: tokio::sync::mpsc::Receiver<Block>,
) {
    let mut pending_transactions = vec![];
    loop {
        {
            tokio::select! {
                Some(block) = block_receiver.recv() => {
                    let mut ledger = shared_ledger.lock().await;
                    ledger.add_block(block);
                    ledger.save_to_file().await.unwrap();
                }
                Some(tx) = receiver.recv() => {
                    pending_transactions.push(tx);
                    if MAX_TRANSACTIONS_PER_BLOCK <= pending_transactions.len() {
                        let mut ledger = shared_ledger.lock().await;
                        let txs_to_mine = pending_transactions.drain(..MAX_TRANSACTIONS_PER_BLOCK).collect();
                        ledger.mine_block(txs_to_mine);
                        ledger.save_to_file().await.unwrap();
                    }
                }
                _ = tokio::time::sleep(tokio::time::Duration::from_secs(10)) => {
                    if !pending_transactions.is_empty() {
                        let mut ledger = shared_ledger.lock().await;
                        let txs_to_mine = std::mem::take(&mut pending_transactions);
                        ledger.mine_block(txs_to_mine);
                        ledger.save_to_file().await.unwrap();

                    }
                }
            }
        }
    }
}
