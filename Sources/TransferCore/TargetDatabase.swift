import PostgresNIO

/// Database B: the target account and the set of transfers already credited.
///
/// `credit` must be atomic (the balance and the set change together) and
/// idempotent (crediting an id a second time changes nothing), so the
/// service can repeat it after any failure without moving a unit twice.
public protocol TargetDatabase: Sendable {
    /// Credits one unit per id not credited yet; ids already credited are
    /// skipped. Returns how many units it added.
    @discardableResult
    func credit(_ ids: [Int64]) async throws -> Int
    /// The balance of B.
    func balance() async throws -> Int64
    /// The ids credited so far.
    func applied() async throws -> IDSummary
    /// Creates the schema if needed, empties the credited set, sets B to 0.
    func reset() async throws
    /// Transactions the target aborted on a conflict and ran again.
    var conflicts: Int { get }
}

extension TargetDatabase {
    public var conflicts: Int { 0 }
}

/// Database B in PostgreSQL:
///
/// ```sql
/// accounts (id text PRIMARY KEY, balance bigint)
/// applied  (transfer_id bigint PRIMARY KEY, gid text)
/// ```
public struct PostgresTarget: TargetDatabase {
    /// The target account.
    public static let account = "B"

    let client: PostgresClient

    public init(client: PostgresClient) {
        self.client = client
    }

    static let schema = [
        "CREATE TABLE IF NOT EXISTS accounts (id text PRIMARY KEY, balance bigint NOT NULL)",
        "CREATE TABLE IF NOT EXISTS applied (transfer_id bigint PRIMARY KEY, gid text)",
        "CREATE INDEX IF NOT EXISTS applied_gid ON applied (gid) WHERE gid IS NOT NULL",
    ]

    /// One statement: insert the ids into `applied`, skipping those already
    /// there, and add the number actually inserted to B.
    public func credit(_ ids: [Int64]) async throws -> Int {
        let rows = try await client.query(
            """
            WITH new AS (
                INSERT INTO applied (transfer_id) SELECT unnest(\(ids)::bigint[])
                ON CONFLICT (transfer_id) DO NOTHING
                RETURNING 1
            )
            UPDATE accounts SET balance = balance + (SELECT count(*) FROM new) WHERE id = \(Self.account)
            RETURNING (SELECT count(*) FROM new)
            """
        )
        for try await added in rows.decode(Int64.self) {
            return Int(added)
        }
        throw TransferError.missing("account \(Self.account) in database B")
    }

    /// `Flaw.blindCredit`: records the ids like `credit`, but adds all of
    /// them to B, also those credited before; a repeated credit counts twice.
    @discardableResult
    public func creditBlindly(_ ids: [Int64]) async throws -> Int {
        try await client.query(
            """
            WITH new AS (
                INSERT INTO applied (transfer_id) SELECT unnest(\(ids)::bigint[])
                ON CONFLICT (transfer_id) DO NOTHING
                RETURNING 1
            )
            UPDATE accounts SET balance = balance + \(Int64(ids.count)) WHERE id = \(Self.account)
            """
        )
        return ids.count
    }

    /// Transactions left prepared on this server (two-phase commit).
    public func preparedCount() async throws -> Int64 {
        let rows = try await client.query("SELECT count(*) FROM pg_prepared_xacts")
        for try await count in rows.decode(Int64.self) {
            return count
        }
        return 0
    }

    public func balance() async throws -> Int64 {
        let rows = try await client.query("SELECT balance FROM accounts WHERE id = \(Self.account)")
        for try await balance in rows.decode(Int64.self) {
            return balance
        }
        throw TransferError.missing("account \(Self.account) in database B")
    }

    public func applied() async throws -> IDSummary {
        let rows = try await client.query(
            """
            SELECT count(*), coalesce(min(transfer_id), 0), coalesce(max(transfer_id), 0),
                   coalesce(sum(transfer_id), 0)::bigint
            FROM applied
            """
        )
        for try await (count, minimum, maximum, sum) in rows.decode((Int64, Int64, Int64, Int64).self) {
            return IDSummary(count: count, minimum: minimum, maximum: maximum, sum: sum)
        }
        throw TransferError.missing("applied in database B")
    }

    public func reset() async throws {
        for statement in Self.schema {
            try await client.query(PostgresQuery(unsafeSQL: statement))
        }
        try await client.query("TRUNCATE applied")
        try await client.query(
            """
            INSERT INTO accounts (id, balance) VALUES (\(Self.account), 0)
            ON CONFLICT (id) DO UPDATE SET balance = 0
            """
        )
    }
}
