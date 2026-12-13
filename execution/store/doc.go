// Package store persists one account's ledger: the SQLite store, its in-memory twin, the typed Repository
// both implement, the schema and migrations, the sender lease lock and the audit archive.
//
// Store is the only writer of account records. Every write goes through one transaction boundary
// (Store.commit, which owns the Book posting session of the transaction); reads go through the same typed
// Repository, so SQL lives only in repository_sql.go and the in-memory implementation is held to the same
// contract (repository_contract_test.go).
//
// Invariants:
//   - Persist before send: an order exists as Prepared in the store before any adapter call; the
//     Prepared -> Sending -> ... transitions are committed with the facts that justify them.
//   - One physical account has one Store writer: OpenStore takes an OS lease (store_lock*.go) on top of the
//     in-process AccountRegistry owner.
//   - A fill, its allocation, lot update, cash, fee, ledger entry and checkpoint commit together or not at
//     all; replaying a fill by trade id is a no-op.
//   - Within one write transaction the SQLite repository caches the rows it has read and defers the writes of
//     rows that are rewritten (account cash and checkpoint, event checkpoint stamps, strategy and order rows,
//     ledger postings, Book records) to one batched statement per table before COMMIT (repository_sql_buf.go);
//     any statement that could observe them flushes first, so the repository behaves as if every call ran
//     its own statement. Durable OrderState, ExchangeFill and order-definition payloads are compact binary
//     (payload_codec.go, schema 6); readers go through EventJSON.
//   - Writes are serialized on one connection; read-only queries (Store.ReadRecord) run on a pool of WAL
//     snapshot connections and never wait for the writer. Several fills of one owner step commit as one
//     transaction (Store.ApplyFills), never across a send.
//   - The in-memory backend rolls back with an undo log and, like SQLite, never exposes a half-applied event.
//   - Store reads the Book and domain plans from execution/ledger and holds no market data: FX, calendars and
//     marks arrive through ledger.LedgerEnv (Store.UseEnv).
//   - This package imports only execution/ledger and execution/dnum among the execution packages.
package store
