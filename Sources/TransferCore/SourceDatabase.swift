import PostgresNIO

/// Database A (PostgreSQL): the source account and the journal of transfers.
///
/// ```sql
/// accounts  (id text PRIMARY KEY, balance bigint CHECK (balance >= 0))
/// transfers (id bigint identity PRIMARY KEY, created_at timestamptz,
///            done boolean, gid text)
/// ```
///
/// A debit takes units from account A and writes one `transfers` row per
/// unit in the same statement, so every unit that left A has a journal row
/// and the other way round (`Labs/07-transfer/design.md`).
public struct SourceDatabase: Sendable {
    /// The source account.
    public static let account = "A"

    let client: PostgresClient

    public init(client: PostgresClient) {
        self.client = client
    }

    static let schema = [
        "CREATE TABLE IF NOT EXISTS accounts (id text PRIMARY KEY, balance bigint NOT NULL CHECK (balance >= 0))",
        """
        CREATE TABLE IF NOT EXISTS transfers (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            done boolean NOT NULL DEFAULT false,
            gid text
        )
        """,
        // Recovery reads the pending transfers; they are few, the table is not.
        "CREATE INDEX IF NOT EXISTS transfers_pending ON transfers (id) WHERE NOT done",
        // Two-phase commit looks transfers up by their global id.
        "CREATE INDEX IF NOT EXISTS transfers_gid ON transfers (gid) WHERE gid IS NOT NULL",
    ]

    /// Creates the tables if needed, empties the journal and sets A to `units`.
    public func reset(units: Int64) async throws {
        for statement in Self.schema {
            try await client.query(PostgresQuery(unsafeSQL: statement))
        }
        try await client.query("TRUNCATE transfers RESTART IDENTITY")
        try await client.query(
            """
            INSERT INTO accounts (id, balance) VALUES (\(Self.account), \(units))
            ON CONFLICT (id) DO UPDATE SET balance = EXCLUDED.balance
            """
        )
    }

    /// Takes up to `count` units from A and journals each of them, in one
    /// statement (one transaction): the row of A is locked (`FOR UPDATE`),
    /// at most its balance is taken, and one `transfers` row is inserted per
    /// unit taken. Returns the new transfer ids; none once A is 0.
    public func debit(upTo count: Int) async throws -> [Int64] {
        let rows = try await client.query(
            """
            WITH take AS (
                SELECT least(balance, \(Int64(count))) AS units FROM accounts WHERE id = \(Self.account) FOR UPDATE
            ), debit AS (
                UPDATE accounts SET balance = balance - take.units FROM take
                WHERE accounts.id = \(Self.account) AND take.units > 0
                RETURNING take.units
            )
            INSERT INTO transfers (done) SELECT false FROM debit, generate_series(1, debit.units)
            RETURNING id
            """
        )
        var ids: [Int64] = []
        ids.reserveCapacity(count)
        for try await id in rows.decode(Int64.self) {
            ids.append(id)
        }
        return ids
    }

    /// `Flaw.splitDebit`: the same as `debit`, but the units leave A in one
    /// transaction and the journal rows are written in a second one. A crash
    /// between the two loses the units: they left A and nothing records them.
    public func debitInTwoSteps(upTo count: Int) async throws -> [Int64] {
        let taken = try await client.query(
            """
            UPDATE accounts SET balance = balance - take.units
            FROM (SELECT least(balance, \(Int64(count))) AS units FROM accounts WHERE id = \(Self.account) FOR UPDATE) AS take
            WHERE accounts.id = \(Self.account) AND take.units > 0
            RETURNING take.units
            """
        )
        var units: Int64 = 0
        for try await value in taken.decode(Int64.self) {
            units = value
        }
        if units == 0 {
            return []
        }
        let rows = try await client.query(
            "INSERT INTO transfers (done) SELECT false FROM generate_series(1, \(units)) RETURNING id"
        )
        var ids: [Int64] = []
        for try await id in rows.decode(Int64.self) {
            ids.append(id)
        }
        return ids
    }

    /// Marks transfers as credited, so recovery leaves them alone.
    public func markDone(_ ids: [Int64]) async throws {
        try await client.query("UPDATE transfers SET done = true WHERE id = ANY(\(ids)) AND NOT done")
    }

    /// Transfers not marked done and at least `age` old, oldest first.
    public func pending(olderThan age: Duration, limit: Int) async throws -> [Int64] {
        let milliseconds = Int64(age.components.seconds * 1000 + age.components.attoseconds / 1_000_000_000_000_000)
        let rows = try await client.query(
            """
            SELECT id FROM transfers
            WHERE NOT done AND created_at <= clock_timestamp() - make_interval(secs => \(Double(milliseconds) / 1000))
            ORDER BY id LIMIT \(Int64(limit))
            """
        )
        var ids: [Int64] = []
        for try await id in rows.decode(Int64.self) {
            ids.append(id)
        }
        return ids
    }

    /// Transactions left prepared on this server (two-phase commit).
    public func preparedCount() async throws -> Int64 {
        let rows = try await client.query("SELECT count(*) FROM pg_prepared_xacts")
        for try await count in rows.decode(Int64.self) {
            return count
        }
        return 0
    }

    /// The balance of A.
    public func balance() async throws -> Int64 {
        let rows = try await client.query("SELECT balance FROM accounts WHERE id = \(Self.account)")
        for try await balance in rows.decode(Int64.self) {
            return balance
        }
        throw TransferError.missing("account \(Self.account) in database A")
    }

    /// The journal: how many transfers, how many not yet marked done, and a
    /// fingerprint of the ids (min, max, sum) to compare with the target.
    public func journal() async throws -> (summary: IDSummary, pending: Int64) {
        let rows = try await client.query(
            """
            SELECT count(*), coalesce(min(id), 0), coalesce(max(id), 0), coalesce(sum(id), 0)::bigint,
                   count(*) FILTER (WHERE NOT done)
            FROM transfers
            """
        )
        for try await (count, minimum, maximum, sum, pending) in rows.decode((Int64, Int64, Int64, Int64, Int64).self) {
            return (IDSummary(count: count, minimum: minimum, maximum: maximum, sum: sum), pending)
        }
        throw TransferError.missing("transfers in database A")
    }
}

/// Count, smallest, largest and sum of a set of transfer ids: equal on both
/// sides means (for ids 1...n without gaps) the same set.
public struct IDSummary: Sendable, Equatable, CustomStringConvertible {
    public var count: Int64
    public var minimum: Int64
    public var maximum: Int64
    public var sum: Int64

    public init(count: Int64, minimum: Int64, maximum: Int64, sum: Int64) {
        self.count = count
        self.minimum = minimum
        self.maximum = maximum
        self.sum = sum
    }

    public var description: String { "\(count) ids \(minimum)...\(maximum), sum \(sum)" }
}

public enum TransferError: Error, CustomStringConvertible {
    case missing(String)
    case protocolViolation(String)

    public var description: String {
        switch self {
        case .missing(let what): "missing: \(what)"
        case .protocolViolation(let what): what
        }
    }
}
