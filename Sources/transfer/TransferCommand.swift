import ArgumentParser
#if canImport(Glibc)
import Glibc
#endif
import CommandLineSupport
import CounterCore
import PostgresNIO
import TransferCore

/// Which database holds B.
enum TargetKind: String, CaseIterable, ExpressibleByArgument {
    /// A second PostgreSQL server (variant PP).
    case postgres
    /// The MongoDB replica set (variant PM).
    case mongo

    var variant: String { self == .postgres ? "PP" : "PM" }
}

extension MongoTarget.Mode: ExpressibleByArgument {}
extension Flaw: ExpressibleByArgument {}

/// How the service keeps the invariant.
enum Design: String, CaseIterable, ExpressibleByArgument {
    /// Journal in A, idempotent credit in B, recovery of pending transfers.
    case outbox
    /// Two-phase commit across both PostgreSQL servers (--target postgres).
    case twophase
}

/// Where the databases are and which target to use.
struct Databases: ParsableArguments {
    @Option(help: "Database B: \(TargetKind.allValueStrings.joined(separator: "|")).")
    var target: TargetKind = .postgres

    @Option(name: .customLong("pg-a"), help: "PostgreSQL URL of database A.")
    var sourceURL = "postgres://postgres@127.0.0.1:21470/postgres"

    @Option(name: .customLong("pg-b"), help: "PostgreSQL URL of database B (--target postgres).")
    var targetURL = "postgres://postgres@127.0.0.1:21471/postgres"

    @Option(name: .customLong("mongo-url"), help: "MongoDB replica set URL of database B (--target mongo).")
    var mongoURL = "mongodb://127.0.0.1:21430,127.0.0.1:21431,127.0.0.1:21432/?replicaSet=rs0"

    @Option(name: .customLong("mongo-mode"), help: "With --target mongo: how B is kept: \(MongoTarget.Mode.allValueStrings.joined(separator: "|")) (a balance document updated in a transaction, or the count of credited transfers).")
    var mongoMode = MongoTarget.Mode.transaction

    /// PP, PM (balance document and transactions) or PM-ledger.
    var variant: String {
        switch target {
        case .postgres: "PP"
        case .mongo: mongoMode == .transaction ? "PM" : "PM-ledger"
        }
    }

    /// Every service connection waits at most this long for a row lock, so
    /// a lock held by a transaction left prepared cannot pile up waiting
    /// statements (and their pooled connections) without end.
    static let sessionSettings = [("lock_timeout", "5s")]

    /// Opens both databases with pools of `connections`, runs `body`, closes them.
    func with<Result: Sendable>(
        connections: Int,
        _ body: (SourceDatabase, any TargetDatabase) async throws -> Result
    ) async throws -> Result {
        try await withPair(connections: connections, recoveryConnections: 0) { work, _ in
            try await body(work.0, work.1)
        }
    }

    /// Like `with`, plus a second pair of handles on pools of their own
    /// (`recoveryConnections` each), so recovery never waits behind workers
    /// for a connection. MongoDB has one client for both.
    ///
    /// `flaw` applies the defects of `Flaw` that live in the connections:
    /// `synchronous_commit = off` towards A or B, `w: 1` towards MongoDB.
    func withPair<Result: Sendable>(
        connections: Int,
        recoveryConnections: Int,
        flaw: Flaw? = nil,
        _ body: ((SourceDatabase, any TargetDatabase), (SourceDatabase, any TargetDatabase)) async throws -> Result
    ) async throws -> Result {
        let asynchronous = [("synchronous_commit", "off")]
        let sourceSettings = Self.sessionSettings + (flaw == .asyncA ? asynchronous : [])
        let targetSettings = Self.sessionSettings + (flaw == .asyncB ? asynchronous : [])
        let sourceEndpoint = try PostgresEndpoint(url: sourceURL)
        let source = PostgresClient(configuration: sourceEndpoint.clientConfiguration(maximumConnections: connections, sessionSettings: sourceSettings))
        let sourceRecovery = PostgresClient(configuration: sourceEndpoint.clientConfiguration(maximumConnections: max(recoveryConnections, 1), sessionSettings: sourceSettings))
        return try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask { await source.run() }
            group.addTask { await sourceRecovery.run() }
            defer { group.cancelAll() }
            switch target {
            case .postgres:
                let targetEndpoint = try PostgresEndpoint(url: targetURL)
                let target = PostgresClient(configuration: targetEndpoint.clientConfiguration(maximumConnections: connections, sessionSettings: targetSettings))
                let targetRecovery = PostgresClient(configuration: targetEndpoint.clientConfiguration(maximumConnections: max(recoveryConnections, 1), sessionSettings: targetSettings))
                group.addTask { await target.run() }
                group.addTask { await targetRecovery.run() }
                return try await body(
                    (SourceDatabase(client: source), PostgresTarget(client: target)),
                    (SourceDatabase(client: sourceRecovery), PostgresTarget(client: targetRecovery))
                )
            case .mongo:
                let target = try await MongoTarget(url: mongoURL, mode: mongoMode, acknowledgeByPrimaryOnly: flaw == .w1)
                do {
                    let result = try await body((SourceDatabase(client: source), target), (SourceDatabase(client: sourceRecovery), target))
                    await target.close()
                    return result
                } catch {
                    await target.close()
                    throw error
                }
            }
        }
    }
}

@main
struct TransferCommand: AsyncParsableCommand {
    static let configuration = CommandConfiguration(
        commandName: "transfer",
        abstract: "Task Adv 2: move units from account A (PostgreSQL) to account B (PostgreSQL or MongoDB).",
        subcommands: [Reset.self, Run.self, Status.self, Watch.self, Reconcile.self]
    )
}

struct Reset: AsyncParsableCommand {
    static let configuration = CommandConfiguration(abstract: "Creates the schema and sets A to --units, B to 0, with empty journals.")

    @OptionGroup var databases: Databases

    @Option(help: "Units in A.")
    var units: Int64 = 1_000_000

    func run() async throws {
        try await databases.with(connections: 2) { source, target in
            // A killed two-phase run can leave prepared transactions, which
            // keep their locks: roll them back first.
            if let target = target as? PostgresTarget {
                try await TwoPhaseStrategy.rollBackAll(source: source, target: target)
            }
            try await source.reset(units: units)
            try await target.reset()
        }
    }
}

struct Run: AsyncParsableCommand {
    static let configuration = CommandConfiguration(
        abstract: "Runs the transfer service until A is 0 and nothing is pending; prints one CSV row.",
        discussion: """
            At start it finishes the transfers a previous run left pending, so a \
            service killed with SIGKILL continues where it stopped when started \
            again. Every database step is retried until it succeeds.
            """
    )

    @OptionGroup var databases: Databases

    @Option(help: "Concurrent workers.")
    var workers = 8

    @Option(help: "Units per debit and per credit transaction.")
    var batch = 1

    @Option(help: "How the invariant is kept: \(Design.allValueStrings.joined(separator: "|")).")
    var design = Design.outbox

    @Option(help: "A label for the CSV row.")
    var label = ""

    @Flag(help: "Log every step of --design twophase.")
    var trace = false

    @Option(help: "Negative experiments only: break one part of the journal design on purpose (\(Flaw.allValueStrings.joined(separator: "|"))). A run with a flaw can lose or double units.")
    var unsafe: Flaw?

    @Flag(help: "Print the CSV header first.")
    var header = false

    static let csvHeader = "label,variant,design,workers,batch,seconds,units_per_sec,units,recovered,errors,conflicts"

    func validate() throws {
        guard workers > 0, batch > 0 else { throw ValidationError("--workers and --batch must be positive") }
        if design == .twophase && databases.target != .postgres {
            throw ValidationError("--design twophase needs --target postgres: MongoDB has no PREPARE TRANSACTION")
        }
        if let unsafe {
            guard design == .outbox else { throw ValidationError("--unsafe breaks --design outbox") }
            switch unsafe {
            case .blindCredit, .asyncB:
                guard databases.target == .postgres else { throw ValidationError("--unsafe \(unsafe.rawValue) needs --target postgres") }
            case .w1:
                guard databases.target == .mongo, databases.mongoMode == .ledger else {
                    throw ValidationError("--unsafe w1 needs --target mongo --mongo-mode ledger")
                }
            case .splitDebit, .markFirst, .asyncA:
                break
            }
        }
    }

    func run() async throws {
        var traceLog: (@Sendable (String) -> Void)?
        if trace {
            let start = ContinuousClock.now
            traceLog = { message in
                printToStandardError("trace \(decimalString(start.duration(to: .now).inSeconds, fractionDigits: 3)) s: \(message)")
            }
        }
        let traceSink = traceLog
        let design = self.design
        let flaw = unsafe
        func strategy(_ source: SourceDatabase, _ target: any TargetDatabase) throws -> any TransferStrategy {
            switch design {
            case .outbox:
                return OutboxStrategy(source: source, target: target, flaw: flaw)
            case .twophase:
                guard let target = target as? PostgresTarget else {
                    throw ValidationError("--design twophase needs --target postgres")
                }
                return TwoPhaseStrategy(source: source, target: target, trace: traceSink)
            }
        }
        let outcome = try await databases.withPair(connections: workers + 2, recoveryConnections: 2, flaw: flaw) { work, recovery in
            let target = work.1
            return try await TransferService(
                strategy: try strategy(work.0, work.1),
                recovery: try strategy(recovery.0, recovery.1),
                options: .init(workers: workers, batch: batch),
                conflicts: { target.conflicts },
                log: { printToStandardError("transfer: \($0)") }
            ).run()
        }
        if header { print(Self.csvHeader) }
        let seconds = outcome.elapsed.inSeconds
        let rate = Double(outcome.moved) / max(seconds, 0.001)
        let fields: [String] = [
            label, databases.variant, unsafe.map { "\(design.rawValue)+\($0.rawValue)" } ?? design.rawValue, String(workers), String(batch),
            decimalString(seconds, fractionDigits: 3), decimalString(rate, fractionDigits: 1),
            String(outcome.moved), String(outcome.recovered), String(outcome.errors), String(outcome.conflicts),
        ]
        print(fields.joined(separator: ","))
    }
}

struct Status: AsyncParsableCommand {
    static let configuration = CommandConfiguration(abstract: "Prints A, B, A + B and the pending transfers as one CSV row.")

    @OptionGroup var databases: Databases

    @Flag(help: "Print the CSV header first.")
    var header = false

    func run() async throws {
        let row = try await databases.with(connections: 2) { source, target in
            let a = try await source.balance()
            let b = try await target.balance()
            let pending = try await source.journal().pending
            return "\(a),\(b),\(a + b),\(pending)"
        }
        if header { print("a,b,sum,pending") }
        print(row)
    }
}

struct Watch: AsyncParsableCommand {
    static let configuration = CommandConfiguration(
        abstract: "Prints seconds,a,b,sum,pending every --interval until stopped, or until A <= --until-a.",
        discussion: """
            Connects once and reads A, B and the pending transfers in a loop. \
            A read that fails (a database is down) prints the row with the \
            missing values empty and goes on. Lines are flushed one by one.
            """
    )

    @OptionGroup var databases: Databases

    @Option(help: "Seconds between reads.")
    var interval = 0.2

    @Option(name: .customLong("until-a"), help: "Exit as soon as A is at most this.")
    var untilA: Int64?

    func run() async throws {
        let interval = self.interval
        let untilA = self.untilA
        try await databases.with(connections: 2) { source, target in
            let clock = ContinuousClock()
            let start = clock.now
            writeLine("seconds,a,b,sum,pending")
            while true {
                let at = start.duration(to: clock.now).inSeconds
                let a = try? await withTimeoutPublic(.seconds(2)) { try await source.balance() }
                let b = try? await withTimeoutPublic(.seconds(2)) { try await target.balance() }
                let pending = try? await withTimeoutPublic(.seconds(2)) { try await source.journal().pending }
                let sum = a.flatMap { a in b.map { a + $0 } }
                let fields = [a, b, sum, pending].map { $0.map(String.init) ?? "" }
                writeLine("\(decimalString(at, fractionDigits: 2)),\(fields.joined(separator: ","))")
                if let untilA, let a, a <= untilA {
                    return
                }
                try await Task.sleep(for: .milliseconds(Int64(interval * 1000)))
            }
        }
    }
}

/// Writes a line to standard output unbuffered, so a reader of a pipe sees it at once.
func writeLine(_ line: String) {
    print(line)
    fflush(nil)
}

struct Reconcile: AsyncParsableCommand {
    static let configuration = CommandConfiguration(
        abstract: "Checks the final state and the settled sum after a run; exits with status 2 if a check fails.",
        discussion: """
            Reads A, B, the journal of transfers in A and the set of credited \
            transfers in B, and checks: A = 0, B = --units, A + B = --units, no \
            transfer pending, the journal has exactly the units that left A, B \
            equals the number of credited transfers, and the credited set equals \
            the journal (same count, smallest, largest and sum of ids): no unit \
            lost and none credited twice.
            """
    )

    @OptionGroup var databases: Databases

    @Option(help: "Units the run started with in A.")
    var units: Int64 = 1_000_000

    @Option(help: "A label for the CSV row.")
    var label = ""

    @Flag(help: "Print the CSV header first.")
    var header = false

    func run() async throws {
        let (a, b, journal, pending, applied, prepared) = try await databases.with(connections: 2) { source, target in
            let journal = try await source.journal()
            var prepared = try await source.preparedCount()
            if let target = target as? PostgresTarget {
                prepared += try await target.preparedCount()
            }
            return (try await source.balance(), try await target.balance(), journal.summary, journal.pending,
                    try await target.applied(), prepared)
        }
        let checks: [(String, Bool)] = [
            ("A = 0", a == 0),
            ("B = \(units)", b == units),
            ("A + B = \(units) (settled sum)", a + b == units),
            ("no transfer pending", pending == 0),
            ("no prepared transaction left", prepared == 0),
            ("journal = units that left A", journal.count == units - a),
            ("B = credited transfers", applied.count == b),
            ("credited set = journal", applied == journal),
        ]
        printToStandardError("A = \(a), B = \(b), A + B = \(a + b), pending \(pending)")
        printToStandardError("journal in A: \(journal)")
        printToStandardError("credited in B: \(applied)")
        for (name, ok) in checks {
            printToStandardError("\(ok ? "ok    " : "FAILED") \(name)")
        }
        if header { print("label,variant,a,b,sum,pending,journal,credited,ok") }
        let ok = checks.allSatisfy(\.1)
        print("\(label),\(databases.variant),\(a),\(b),\(a + b),\(pending),\(journal.count),\(applied.count),\(ok)")
        if !ok { throw ExitCode(2) }
    }
}
