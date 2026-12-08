import Synchronization

/// How units get from A to B: one strategy per design.
public protocol TransferStrategy: Sendable {
    /// Moves up to `count` units end to end, retrying its database steps;
    /// returns how many it moved, 0 once A is 0.
    func move(upTo count: Int, onError: @escaping @Sendable (any Error) -> Void) async throws -> Int
    /// Finishes what crashed workers left half done (at least `age` old);
    /// returns how many units it settled.
    func recover(olderThan age: Duration, onError: @escaping @Sendable (any Error) -> Void) async throws -> Int
}

/// The journal design (`Labs/07-transfer/design.md`): debit A and journal
/// each unit in one transaction, credit B idempotently, mark the journal
/// rows done. Every step is retried on its own until it succeeds, so a
/// worker keeps its transfer ids across a database restart. A step whose
/// outcome is unknown (the connection died during the commit) is left to
/// recovery: a debit that did commit shows up as pending, and crediting it
/// again is harmless.
public struct OutboxStrategy: TransferStrategy {
    let source: SourceDatabase
    let target: any TargetDatabase

    public init(source: SourceDatabase, target: any TargetDatabase) {
        self.source = source
        self.target = target
    }

    public func move(upTo count: Int, onError: @escaping @Sendable (any Error) -> Void) async throws -> Int {
        let ids = try await retryForever(onError: onError) { [source] in try await source.debit(upTo: count) }
        if ids.isEmpty {
            return 0
        }
        try await retryForever(onError: onError) { [target] in try await target.credit(ids) }
        try await retryForever(onError: onError) { [source] in try await source.markDone(ids) }
        return ids.count
    }

    public func recover(olderThan age: Duration, onError: @escaping @Sendable (any Error) -> Void) async throws -> Int {
        var settled = 0
        while true {
            let ids = try await retryForever(onError: onError) { [source] in
                try await source.pending(olderThan: age, limit: 1000)
            }
            if ids.isEmpty {
                return settled
            }
            try await retryForever(onError: onError) { [target] in try await target.credit(ids) }
            try await retryForever(onError: onError) { [source] in try await source.markDone(ids) }
            settled += ids.count
        }
    }
}

/// The transfer service: `workers` concurrent workers move units with a
/// strategy until A is 0, and a recovery loop finishes what crashed workers
/// (of this run or of a service that was killed) left half done.
public final class TransferService: Sendable {
    public struct Options: Sendable {
        public var workers: Int
        /// Units per transaction (1: one unit per operation and transaction).
        public var batch: Int
        /// How often recovery runs while workers are busy.
        public var recoveryInterval: Duration = .seconds(2)
        /// Recovery leaves younger work to its workers.
        public var recoveryAge: Duration = .seconds(15)

        public init(workers: Int, batch: Int = 1) {
            self.workers = workers
            self.batch = batch
        }
    }

    /// What a run did.
    public struct Outcome: Sendable {
        public var elapsed: Duration
        /// Units the workers moved.
        public var moved: Int
        /// Units recovery settled.
        public var recovered: Int
        /// Failed attempts that were retried.
        public var errors: Int
        /// Target transactions aborted on a conflict and run again.
        public var conflicts: Int
    }

    let strategy: any TransferStrategy
    /// The same design on its own connections, so recovery can always run.
    let recovery: any TransferStrategy
    let conflicts: @Sendable () -> Int
    let options: Options
    let log: @Sendable (String) -> Void

    let moved = Atomic<Int>(0)
    let recovered = Atomic<Int>(0)
    let errors = Atomic<Int>(0)
    let workersDone = Atomic<Bool>(false)
    private let lastErrorLog = Mutex<ContinuousClock.Instant?>(nil)

    public init(
        strategy: any TransferStrategy,
        recovery: (any TransferStrategy)? = nil,
        options: Options,
        conflicts: @escaping @Sendable () -> Int = { 0 },
        log: @escaping @Sendable (String) -> Void
    ) {
        self.strategy = strategy
        self.recovery = recovery ?? strategy
        self.options = options
        self.conflicts = conflicts
        self.log = log
    }

    /// Runs until A is 0 and nothing is left half done.
    public func run() async throws -> Outcome {
        let clock = ContinuousClock()
        let start = clock.now
        // Whatever is half done now belongs to a service that died: finish
        // it before new work starts.
        try await recover(olderThan: .zero)

        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask { try await self.recoveryLoop() }
            group.addTask { try await self.progressLoop(start: start) }
            try await withThrowingTaskGroup(of: Void.self) { workers in
                for _ in 0..<options.workers {
                    workers.addTask { try await self.worker() }
                }
                try await workers.waitForAll()
            }
            workersDone.store(true, ordering: .relaxed)
            group.cancelAll()
            while let _ = try? await group.next() {}
        }
        // The workers are gone: whatever is left is recovery's.
        try await recover(olderThan: .zero)
        return Outcome(
            elapsed: start.duration(to: clock.now),
            moved: moved.load(ordering: .relaxed),
            recovered: recovered.load(ordering: .relaxed),
            errors: errors.load(ordering: .relaxed),
            conflicts: conflicts()
        )
    }

    private func worker() async throws {
        let onError: @Sendable (any Error) -> Void = { [self] in noteError($0) }
        while true {
            let count = try await strategy.move(upTo: options.batch, onError: onError)
            if count == 0 {
                return
            }
            moved.add(count, ordering: .relaxed)
        }
    }

    private func recoveryLoop() async throws {
        while true {
            try await Task.sleep(for: options.recoveryInterval)
            try await recover(olderThan: options.recoveryAge)
        }
    }

    private func recover(olderThan age: Duration) async throws {
        let settled = try await recovery.recover(olderThan: age, onError: { [self] in noteError($0) })
        if settled > 0 {
            recovered.add(settled, ordering: .relaxed)
            log("recovery: \(settled) units settled")
        }
    }

    private func progressLoop(start: ContinuousClock.Instant) async throws {
        while !workersDone.load(ordering: .relaxed) {
            try await Task.sleep(for: .seconds(1))
            let seconds = start.duration(to: ContinuousClock.now).components.seconds
            log("progress: \(seconds) s, \(moved.load(ordering: .relaxed)) units, \(errors.load(ordering: .relaxed)) errors")
        }
    }

    /// Counts a failed attempt; logs at most one error a second.
    private func noteError(_ error: any Error) {
        errors.add(1, ordering: .relaxed)
        let now = ContinuousClock.now
        let shouldLog = lastErrorLog.withLock { last in
            guard last.map({ $0.duration(to: now) >= .seconds(1) }) ?? true else { return false }
            last = now
            return true
        }
        if shouldLog {
            log("retrying after: \(String(reflecting: error).prefix(300))")
        }
    }
}
