//! Serialize host calls on a remote writer. Borrowed views cannot
//! keep a transaction open after the owner has been released.
use datalevin::{
    Error, ErrorKind, KvTransaction, KvTransactionView, Result, Transaction,
};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

pub struct TransactionSlot<T>(Mutex<Option<T>>);

impl<T> TransactionSlot<T> {
    pub fn new(tx: T) -> Arc<Self> {
        Arc::new(Self(Mutex::new(Some(tx))))
    }

    pub fn state(&self) -> MutexGuard<'_, Option<T>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    // Keep transaction requests and the terminal operation serialized.
    pub fn run<R>(&self, run: impl FnOnce(&T) -> Result<R>) -> Result<R> {
        let state = self.state();
        run(state.as_ref().ok_or_else(transaction_closed)?)
    }

    pub fn finish(&self, finish: impl FnOnce(T) -> Result<()>) -> Result<()> {
        let tx = self.state().take().ok_or_else(transaction_closed)?;
        finish(tx)
    }
}

pub fn transaction_closed() -> Error {
    Error::new(ErrorKind::Closed, "Transaction is closed")
}

pub fn run_borrowed<T, R>(
    transaction: &Weak<TransactionSlot<T>>,
    run: impl FnOnce(&T) -> Result<R>,
) -> Result<R> {
    transaction
        .upgrade()
        .ok_or_else(transaction_closed)?
        .run(run)
}

#[derive(Clone)]
pub enum KvScope {
    Standalone(Arc<TransactionSlot<KvTransaction>>),
    Datalog(Weak<TransactionSlot<Transaction>>),
}

pub enum BorrowedKvScope {
    Standalone(Weak<TransactionSlot<KvTransaction>>),
    Datalog(Weak<TransactionSlot<Transaction>>),
}

impl KvScope {
    pub fn borrow(&self) -> BorrowedKvScope {
        match self {
            Self::Standalone(tx) => {
                BorrowedKvScope::Standalone(Arc::downgrade(tx))
            }
            Self::Datalog(tx) => BorrowedKvScope::Datalog(tx.clone()),
        }
    }
}

impl BorrowedKvScope {
    pub fn run<R>(
        &self,
        run: impl FnOnce(&KvTransactionView<'_>) -> Result<R>,
    ) -> Result<R> {
        match self {
            Self::Standalone(tx) => run_borrowed(tx, |tx| run(&tx.kv_view())),
            Self::Datalog(tx) => run_borrowed(tx, |tx| run(&tx.datalog_kv())),
        }
    }
}
