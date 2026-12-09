import Logging
import PostgresNIO

/// The alternative for PostgreSQL → PostgreSQL (`Labs/07-transfer/design.md`):
/// two-phase commit, with this service as the coordinator.
///
/// One move: on a connection to A, `BEGIN`, debit and journal the units
/// (rows with the global id `gid`, already `done`), `PREPARE TRANSACTION
/// gid`; on a connection to B, `BEGIN`, credit them (rows of `applied` with
/// the same `gid`), `PREPARE TRANSACTION gid`; then `COMMIT PREPARED gid` on
/// A and on B. A prepared transaction survives a crash of its server and
/// keeps its locks (the row of A included) until it is committed or rolled
/// back.
///
/// Until both sides are prepared, a failure rolls back whatever was
/// prepared and the move starts over with a new gid. Once both are
/// prepared, the decision is commit, and committing is retried until it
/// succeeds. Recovery resolves the transactions crashed coordinators left
/// prepared: a gid that is prepared or committed on both sides (both voted
/// yes) is committed, any other is rolled back. The gid in `transfers` and
/// `applied` tells "committed" apart from "never prepared".
///
/// A worker and recovery (of this service or of a second instance) can try
/// to resolve the same gid at once, one towards commit and the other
/// towards rollback: a worker that stalled for longer than the recovery age
/// and then gave up on its prepare, say. So the outcome on A is the
/// decision, and B is resolved only after A, always the same way as A
/// (`resolve`). Nobody touches B before A's outcome is final, so B cannot
/// end up committed while A rolled back, or the other way round.
public struct TwoPhaseStrategy: TransferStrategy {
    let a: PostgresClient
    let b: PostgresClient
    private static let logger: Logger = {
        var logger = Logger(label: "transfer.2pc")
        logger.logLevel = .critical
        return logger
    }()
    /// Every gid of this service starts with this, so recovery leaves other
    /// prepared transactions alone.
    static let prefix = "adv2-"

    let trace: (@Sendable (String) -> Void)?

    public init(source: SourceDatabase, target: PostgresTarget, trace: (@Sendable (String) -> Void)? = nil) {
        self.a = source.client
        self.b = target.client
        self.trace = trace
    }

    /// Rolls back every prepared transaction of this service on both
    /// servers: for `reset`, so a killed run cannot leave locks behind.
    public static func rollBackAll(source: SourceDatabase, target: PostgresTarget) async throws {
        for client in [source.client, target.client] {
            for gid in try await prepared(on: client).keys {
                try await client.query(PostgresQuery(unsafeSQL: "ROLLBACK PREPARED '\(gid)'"))
            }
        }
    }

    /// Runs `body` in a transaction opened on one connection of `client`;
    /// if `body` throws, the transaction is rolled back before the
    /// connection goes back to the pool.
    static func inTransaction<Value: Sendable>(
        _ client: PostgresClient,
        _ body: (PostgresConnection) async throws -> Value
    ) async throws -> Value {
        try await client.withConnection { connection in
            try await connection.query("BEGIN", logger: logger)
            do {
                return try await body(connection)
            } catch {
                _ = try? await connection.query("ROLLBACK", logger: logger)
                throw error
            }
        }
    }

    public func move(upTo count: Int, onError: @escaping @Sendable (any Error) -> Void) async throws -> Int {
        while true {
            let gid = Self.prefix + (0..<16).map { _ in String(Int.random(in: 0..<16), radix: 16) }.joined()
            let moved: Int
            trace?("\(gid) prepare")
            do {
                moved = try await withTimeout(.seconds(10)) { [a, b] in try await Self.prepareBoth(gid: gid, count: count, a: a, b: b) }
            } catch {
                onError(error)
                trace?("\(gid) prepare failed: \(String(reflecting: error).prefix(120)); rolling back")
                await rollbackQuietly(gid)
                trace?("\(gid) resolved after the failed prepare")
                try await Task.sleep(for: .milliseconds(50))
                continue
            }
            trace?("\(gid) prepared \(moved)")
            if moved == 0 {
                return 0
            }
            // Both voted yes: the decision is commit, unless recovery got to
            // A first and rolled it back (it took this gid for abandoned).
            let committed = try await retryForever(onError: onError) { [a, b] in
                try await Self.resolve(gid, commit: true, a: a, b: b).committed
            }
            trace?("\(gid) \(committed ? "committed" : "rolled back by recovery") on both")
            if committed {
                return moved
            }
        }
    }

    /// Resolves `gid` on both servers, A first: tries `COMMIT PREPARED`
    /// (`commit`) or `ROLLBACK PREPARED` on A; if A no longer has it
    /// prepared, someone else resolved it, and its rows in `transfers` tell
    /// which way. Then B gets the same outcome as A (if B has the gid
    /// prepared; if not, B was resolved the same way already, or its
    /// prepare never happened or comes later and recovery rolls it back).
    /// Returns whether the gid is committed, and whether this call decided
    /// it (resolved A itself).
    @discardableResult
    static func resolve(_ gid: String, commit: Bool, a: PostgresClient, b: PostgresClient) async throws -> (committed: Bool, decidedHere: Bool) {
        let decided = try await finish(gid, commit: commit, on: a)
        let committed: Bool
        if let decided {
            committed = decided
        } else {
            committed = try await Self.committed(gid, on: a, table: "transfers")
        }
        _ = try await finish(gid, commit: committed, on: b)
        return (committed, decided != nil)
    }

    /// `COMMIT PREPARED` or `ROLLBACK PREPARED`; returns `commit` if it
    /// worked, nil if the server has no such prepared transaction.
    private static func finish(_ gid: String, commit: Bool, on client: PostgresClient) async throws -> Bool? {
        do {
            try await client.query(PostgresQuery(unsafeSQL: "\(commit ? "COMMIT" : "ROLLBACK") PREPARED '\(gid)'"))
            return commit
        } catch let error as PSQLError where error.serverInfo?[.sqlState] == "42704" {
            return nil
        }
    }

    /// Phase 1 on both servers; returns the units moved (0 when A is 0, in
    /// which case nothing is prepared).
    static func prepareBoth(gid: String, count: Int, a: PostgresClient, b: PostgresClient) async throws -> Int {
        let ids: [Int64] = try await inTransaction(a) { connection in
            let rows = try await connection.query(
                """
                WITH take AS (
                    SELECT least(balance, \(Int64(count))) AS units FROM accounts WHERE id = \(SourceDatabase.account) FOR UPDATE
                ), debit AS (
                    UPDATE accounts SET balance = balance - take.units FROM take
                    WHERE accounts.id = \(SourceDatabase.account) AND take.units > 0
                    RETURNING take.units
                )
                INSERT INTO transfers (done, gid) SELECT true, \(gid) FROM debit, generate_series(1, debit.units)
                RETURNING id
                """,
                logger: logger
            )
            var ids: [Int64] = []
            for try await id in rows.decode(Int64.self) {
                ids.append(id)
            }
            if ids.isEmpty {
                try await connection.query("ROLLBACK", logger: logger)
            } else {
                try await connection.query(PostgresQuery(unsafeSQL: "PREPARE TRANSACTION '\(gid)'"), logger: logger)
            }
            return ids
        }
        if ids.isEmpty {
            return 0
        }
        try await inTransaction(b) { connection in
            try await connection.query(
                """
                WITH new AS (
                    INSERT INTO applied (transfer_id, gid) SELECT unnest(\(ids)::bigint[]), \(gid)
                    ON CONFLICT (transfer_id) DO NOTHING
                    RETURNING 1
                )
                UPDATE accounts SET balance = balance + (SELECT count(*) FROM new) WHERE id = \(PostgresTarget.account)
                """,
                logger: logger
            )
            try await connection.query(PostgresQuery(unsafeSQL: "PREPARE TRANSACTION '\(gid)'"), logger: logger)
        }
        return ids.count
    }

    static func committed(_ gid: String, on client: PostgresClient, table: String) async throws -> Bool {
        let rows = try await client.query(PostgresQuery(unsafeSQL: "SELECT EXISTS (SELECT 1 FROM \(table) WHERE gid = '\(gid)')"))
        for try await exists in rows.decode(Bool.self) {
            return exists
        }
        return false
    }

    /// Rolls `gid` back after a failed prepare, A first and B the same way
    /// as A ends up (`resolve`). An error or a request that gets no answer
    /// within 5 s leaves the rest to recovery.
    private func rollbackQuietly(_ gid: String) async {
        _ = try? await withTimeout(.seconds(5)) { [a, b] in
            try await Self.resolve(gid, commit: false, a: a, b: b)
        }
    }

    static func prepared(on client: PostgresClient) async throws -> [String: Double] {
        let rows = try await client.query(
            """
            SELECT gid, extract(epoch FROM now() - prepared)::float8 FROM pg_prepared_xacts
            WHERE gid LIKE \(prefix + "%")
            """
        )
        var result: [String: Double] = [:]
        for try await (gid, age) in rows.decode((String, Double).self) {
            result[gid] = age
        }
        return result
    }

    public func recover(olderThan age: Duration, onError: @escaping @Sendable (any Error) -> Void) async throws -> Int {
        let seconds = Double(age.components.seconds) + Double(age.components.attoseconds) / 1e18
        let onA = try await retryForever(onError: onError) { [a] in try await Self.prepared(on: a) }
        let onB = try await retryForever(onError: onError) { [b] in try await Self.prepared(on: b) }
        let stale = Set(onA.filter { $0.value >= seconds }.keys).union(onB.filter { $0.value >= seconds }.keys)
        var settled = 0
        for gid in stale.sorted() {
            let aCommitted = onA[gid] == nil ? try await retryForever(onError: onError) { [a] in
                try await Self.committed(gid, on: a, table: "transfers")
            } : false
            let bCommitted = onB[gid] == nil ? try await retryForever(onError: onError) { [b] in
                try await Self.committed(gid, on: b, table: "applied")
            } : false
            let yesFromA = onA[gid] != nil || aCommitted
            let yesFromB = onB[gid] != nil || bCommitted
            // The wish; A's actual outcome decides (`resolve`): a worker
            // or another recovery may have resolved this gid meanwhile.
            let outcome = try await retryForever(onError: onError) { [a, b] in
                try await Self.resolve(gid, commit: yesFromA && yesFromB, a: a, b: b)
            }
            if outcome.committed && outcome.decidedHere {
                let rows = try await retryForever(onError: onError) { [a] in
                    try await a.query(PostgresQuery(unsafeSQL: "SELECT count(*) FROM transfers WHERE gid = '\(gid)'"))
                        .decode(Int64.self).reduce(0, +)
                }
                settled += Int(rows)
            }
        }
        return settled
    }
}
