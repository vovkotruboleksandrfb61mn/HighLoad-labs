import CounterCore
import Logging
import MongoClient
import MongoKitten
import NIOCore
import NIOPosix
import Synchronization

/// Database B in MongoDB (the replica set of Task 4), database `transfer`:
///
/// ```
/// accounts: { _id: "B", balance: <int64> }
/// applied:  { _id: <transfer id> }      the _id index makes each id unique
/// ```
///
/// A credit is a multi-document transaction, built from raw commands with
/// our own sessions like the retryable writes of `MongoCounterClient`
/// (MongoKitten's transactions send no write concern and do not retry a
/// commit): insert the ids into `applied`, `$inc` B by their number, commit
/// with `writeConcern: majority`, so that a credit, once acknowledged,
/// survives the loss of the primary (Task 4: `w: 1` writes are rolled back).
///
/// The error handling follows the MongoDB transactions specification:
/// * a commit whose reply was lost (network error, or the label
///   `UnknownTransactionCommitResult`) is sent again with the same
///   transaction number, which the server answers from its record;
/// * an error labelled `TransientTransactionError` (failover, a write
///   conflict, the transaction aborted) means nothing was applied: the
///   whole transaction runs again;
/// * a duplicate key error aborts the transaction; then the ids already in
///   `applied` (read with `readConcern: majority`, so a credit that could
///   still be rolled back is not counted) are dropped and the rest is
///   credited in a new transaction. This is what `ON CONFLICT DO NOTHING`
///   does in PostgreSQL.
///
/// In `ledger` mode there is no balance document and no transaction: B is
/// the number of documents in `applied`, and a credit is one `insert` of a
/// document per transfer with `writeConcern: majority`. Each insert is
/// atomic by itself, a duplicate `_id` means "credited already", and no two
/// credits touch the same document, so concurrent workers never conflict.
public final class MongoTarget: TargetDatabase {
    public enum Mode: String, Sendable, CaseIterable {
        /// `applied` plus a balance document, updated in one transaction.
        case transaction
        /// Only `applied`; B is its document count.
        case ledger
    }

    public static let account = "B"
    public static let databaseName = "transfer"

    public let mode: Mode
    /// The write concern of a ledger credit: `majority`, or `1` only for the
    /// negative experiment that shows what it loses (`--unsafe w1`).
    private let creditConcern: Document
    private let cluster: MongoCluster
    private let sessions = Mutex<[Session]>([])
    private let conflictCount = Atomic<Int>(0)

    /// Transactions aborted by a write conflict on document B and run again.
    public var conflicts: Int { conflictCount.load(ordering: .relaxed) }
    private let namespace = MongoNamespace(to: "$cmd", inDatabase: MongoTarget.databaseName)

    /// A logical session: its id and the last transaction number used.
    /// One transaction at a time per session, so sessions are leased.
    final class Session: Sendable {
        let id: Binary
        private let lastNumber = Atomic<Int>(0)

        init() {
            var bytes = (0..<16).map { _ in UInt8.random(in: .min ... .max) }
            bytes[6] = (bytes[6] & 0x0F) | 0x40
            bytes[8] = (bytes[8] & 0x3F) | 0x80
            id = Binary(subType: .uuid, buffer: ByteBuffer(bytes: bytes))
        }

        func nextTransaction() -> Int {
            lastNumber.add(1, ordering: .relaxed).newValue
        }
    }

    /// `acknowledgeByPrimaryOnly` is for a negative experiment only: ledger
    /// credits are acknowledged with `w: 1`, before they reach a majority.
    public init(url: String, mode: Mode = .transaction, acknowledgeByPrimaryOnly: Bool = false) async throws {
        self.mode = mode
        creditConcern = acknowledgeByPrimaryOnly
            ? ["w": Int32(1)] as Document
            : ["w": "majority", "wtimeout": Int32(10_000)] as Document
        let settings = try ConnectionSettings(url)
        var logger = Logger(label: "mongokitten", factory: { StreamLogHandler.standardError(label: $0) })
        logger.logLevel = .critical
        cluster = try await MongoCluster(connectingTo: settings, logger: logger, eventLoopGroup: MultiThreadedEventLoopGroup.singleton)
    }

    public func close() async {
        await cluster.disconnect()
    }

    private func lease() -> Session {
        sessions.withLock { $0.popLast() } ?? Session()
    }

    private func giveBack(_ session: Session) {
        sessions.withLock { $0.append(session) }
    }

    public func credit(_ ids: [Int64]) async throws -> Int {
        if mode == .ledger {
            return try await creditInLedger(ids)
        }
        var remaining = ids
        // Back-off after a write conflict: random, doubling from 1 ms up to
        // 50 ms, so the transactions racing for document B spread out
        // instead of colliding again at once.
        var conflictPause = Duration.milliseconds(1)
        while true {
            let session = lease()
            defer { giveBack(session) }
            do {
                try await creditInTransaction(remaining, session: session)
                return remaining.count
            } catch let failure as MongoCommandFailure where failure.code == 112 && failure.labels.contains("TransientTransactionError") {
                // WriteConflict: another transaction updated document B
                // first. MongoDB aborts instead of waiting for the lock, so
                // run the transaction again after a short random pause.
                conflictCount.add(1, ordering: .relaxed)
                let microseconds = Int64(conflictPause.components.attoseconds / 1_000_000_000_000) + conflictPause.components.seconds * 1_000_000
                try await Task.sleep(for: .microseconds(Int64.random(in: 0...microseconds)))
                conflictPause = min(conflictPause * 2, .milliseconds(50))
            } catch let failure as MongoCommandFailure where failure.code == 11000 {
                // Some ids were credited before (a retry after a crash).
                let already = try await creditedAmong(remaining)
                remaining.removeAll(where: already.contains)
                if remaining.isEmpty {
                    return 0
                }
                if already.isEmpty {
                    // The duplicate is on the primary but not yet on a
                    // majority (or about to be rolled back): wait for either.
                    try await Task.sleep(for: .milliseconds(50))
                }
            }
            // Any other error goes to the caller, which retries the whole
            // credit: the transaction either committed (and the retry finds
            // the ids credited) or did not.
        }
    }

    /// `ledger` mode: one unordered insert of all ids with majority; ids
    /// already credited fail with duplicate key and are skipped. Any other
    /// failure is thrown, and the caller sends the same insert again.
    private func creditInLedger(_ ids: [Int64]) async throws -> Int {
        let command: Document = [
            "insert": "applied",
            "documents": try Document(array: ids.map { ["_id": Int($0)] as Document }),
            "ordered": false,
            "writeConcern": creditConcern,
        ]
        let connection = try await primary()
        let reply = try await connection.execute(command, namespace: namespace).getDocument()
        if let failure = MongoCommandFailure(reply: reply) {
            throw failure
        }
        for case let error as Document in (reply["writeErrors"] as? Document)?.values ?? [] {
            let code: Int? = switch error["code"] {
            case let value as Int32: Int(value)
            case let value as Int: value
            default: nil
            }
            if code != 11000 {
                throw MongoCommandFailure(code: code, codeName: error["codeName"] as? String,
                                          message: error["errmsg"] as? String ?? "write error")
            }
        }
        switch reply["n"] {
        case let value as Int32: return Int(value)
        case let value as Int: return value
        default: return 0
        }
    }

    /// One transaction: insert `ids` into `applied`, add their number to B,
    /// commit with majority. Throws the duplicate key failure (code 11000)
    /// if one of them is credited already, and any other failure as is.
    private func creditInTransaction(_ ids: [Int64], session: Session) async throws {
        let number = session.nextTransaction()
        let lsid: Document = ["id": session.id]
        let connection = try await primary()
        do {
            let insert: Document = [
                "insert": "applied",
                "documents": try Document(array: ids.map { ["_id": Int($0)] as Document }),
                "ordered": true,
                "lsid": lsid,
                "txnNumber": number,
                "startTransaction": true,
                "autocommit": false,
            ]
            let inserted = try await connection.execute(insert, namespace: namespace).getDocument()
            try Self.check(inserted)
            let update: Document = [
                "update": "accounts",
                "updates": [["q": ["_id": Self.account] as Document, "u": ["$inc": ["balance": ids.count] as Document] as Document] as Document] as Document,
                "lsid": lsid,
                "txnNumber": number,
                "autocommit": false,
            ]
            try Self.check(try await connection.execute(update, namespace: namespace).getDocument())
        } catch {
            // Best effort: the server aborts it anyway when it times out.
            let abort: Document = ["abortTransaction": 1, "lsid": lsid, "txnNumber": number, "autocommit": false]
            _ = try? await connection.execute(abort, namespace: .administrativeCommand).getDocument()
            throw error
        }
        try await commit(lsid: lsid, number: number)
    }

    /// `commitTransaction` with majority, sent again (same number) as long
    /// as its outcome is unknown. A commit the server already applied is
    /// answered with success.
    private func commit(lsid: Document, number: Int) async throws {
        let command: Document = [
            "commitTransaction": 1,
            "lsid": lsid,
            "txnNumber": number,
            "autocommit": false,
            "writeConcern": ["w": "majority", "wtimeout": Int32(10_000)] as Document,
        ]
        var pause = Duration.milliseconds(20)
        while true {
            do {
                let connection = try await primary()
                try Self.check(try await connection.execute(command, namespace: .administrativeCommand).getDocument())
                return
            } catch let failure as MongoCommandFailure where failure.labels.contains("TransientTransactionError") {
                // Not committed (e.g. aborted by a failover): the caller
                // runs the whole transaction again.
                throw failure
            } catch {
                let unknown = (error as? MongoCommandFailure).map {
                    $0.labels.contains("UnknownTransactionCommitResult") || $0.isRetryable
                } ?? MongoCommandFailure.isRetryable(error)
                guard unknown else { throw error }
                try await Task.sleep(for: pause)
                pause = min(pause * 2, .seconds(1))
            }
        }
    }

    /// The ids among `ids` that `applied` holds as of the majority-committed data.
    private func creditedAmong(_ ids: [Int64]) async throws -> Set<Int64> {
        let command: Document = [
            "find": "applied",
            "filter": ["_id": ["$in": try Document(array: ids.map { Int($0) as any Primitive })] as Document] as Document,
            "projection": ["_id": 1] as Document,
            "batchSize": Int32(ids.count + 1),
            "readConcern": ["level": "majority"] as Document,
        ]
        let reply = try await run(command)
        guard let batch = (reply["cursor"] as? Document)?["firstBatch"] as? Document else {
            throw MongoCommandFailure(message: "find returned no cursor")
        }
        return Set(batch.values.compactMap { (($0 as? Document)?["_id"] as? Int).map(Int64.init) })
    }

    public func balance() async throws -> Int64 {
        if mode == .ledger {
            return try await applied().count
        }
        let command: Document = [
            "find": "accounts",
            "filter": ["_id": Self.account] as Document,
            "readConcern": ["level": "majority"] as Document,
        ]
        let reply = try await run(command)
        guard let document = ((reply["cursor"] as? Document)?["firstBatch"] as? Document)?.values.first as? Document,
              let balance = document["balance"] as? Int
        else {
            throw TransferError.missing("account \(Self.account) in MongoDB")
        }
        return Int64(balance)
    }

    public func applied() async throws -> IDSummary {
        let command: Document = [
            "aggregate": "applied",
            "pipeline": [
                ["$group": [
                    "_id": Null(),
                    "count": ["$sum": 1] as Document,
                    "minimum": ["$min": "$_id"] as Document,
                    "maximum": ["$max": "$_id"] as Document,
                    "sum": ["$sum": "$_id"] as Document,
                ] as Document] as Document,
            ] as Document,
            "cursor": Document(),
            "readConcern": ["level": "majority"] as Document,
        ]
        let reply = try await run(command)
        guard let group = ((reply["cursor"] as? Document)?["firstBatch"] as? Document)?.values.first as? Document else {
            return IDSummary(count: 0, minimum: 0, maximum: 0, sum: 0)
        }
        func integer(_ key: String) -> Int64 {
            switch group[key] {
            case let value as Int: Int64(value)
            case let value as Int32: Int64(value)
            case let value as Double: Int64(value)
            default: 0
            }
        }
        return IDSummary(count: integer("count"), minimum: integer("minimum"), maximum: integer("maximum"), sum: integer("sum"))
    }

    public func reset() async throws {
        try await drop("applied")
        try await drop("accounts")
        _ = try await run([
            "update": "accounts",
            "updates": [["q": ["_id": Self.account] as Document, "u": ["$set": ["balance": 0] as Document] as Document, "upsert": true] as Document] as Document,
            "writeConcern": ["w": "majority"] as Document,
        ])
        // Creating `applied` now keeps the first transaction from having to.
        _ = try await run(["create": "applied", "writeConcern": ["w": "majority"] as Document])
    }

    /// A connection to the primary. If there is none, the client is told to
    /// discover the replica set again: after all three nodes were killed and
    /// started, MongoKitten's cluster once kept answering "no hosts could be
    /// connected with" for good, while the replica set was back.
    private func primary() async throws -> MongoConnection {
        do {
            return try await cluster.next(for: .writable)
        } catch {
            try? await cluster.reconnect()
            throw error
        }
    }

    /// A collection drop, repeated until it succeeds: a transaction left open
    /// by a killed service holds its locks until it times out (60 s).
    private func drop(_ collection: String) async throws {
        let clock = ContinuousClock()
        let giveUp = clock.now.advanced(by: .seconds(120))
        while true {
            do {
                _ = try await run(["drop": collection, "writeConcern": ["w": "majority"] as Document])
                return
            } catch let failure as MongoCommandFailure where failure.code == 26 {
                return  // NamespaceNotFound: nothing to drop
            } catch {
                guard clock.now < giveUp else { throw error }
                try await Task.sleep(for: .seconds(1))
            }
        }
    }

    private func run(_ command: Document) async throws -> Document {
        let connection = try await primary()
        let reply = try await connection.execute(command, namespace: namespace).getDocument()
        try Self.check(reply)
        return reply
    }

    /// Throws for an error reply, a write concern error or a write error
    /// (a duplicate key comes back as `writeErrors`, not as `ok: 0`).
    static func check(_ reply: Document) throws {
        if let failure = MongoCommandFailure(reply: reply) {
            throw failure
        }
        if let first = (reply["writeErrors"] as? Document)?.values.first as? Document {
            let code: Int? = switch first["code"] {
            case let value as Int32: Int(value)
            case let value as Int: value
            default: nil
            }
            throw MongoCommandFailure(code: code, codeName: first["codeName"] as? String,
                                      message: first["errmsg"] as? String ?? "write error",
                                      labels: (reply["errorLabels"] as? Document)?.values.compactMap { $0 as? String } ?? [])
        }
    }
}
