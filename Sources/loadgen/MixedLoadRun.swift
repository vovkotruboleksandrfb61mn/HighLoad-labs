import AsyncHTTPClient
import CommandLineSupport
import NIOCore
import NIOHTTP1

/// Task Adv 1 extras: a mix of reads and increments over many users, with
/// latencies, and a mode that keeps going when requests fail.
///
/// Every client sends `requests` requests one after another over its own
/// keep-alive connection. Each request picks a user uniformly from
/// `firstUser ..< firstUser + users` and is a read (`GET /count?user_id=N`)
/// with probability `readPercent` %, otherwise an increment
/// (`POST /inc?user_id=N`). The random numbers are seeded per client, so a
/// run is repeatable.
struct MixedLoadRun: Sendable {
    let client: HTTPClient
    let baseURL: String
    let clients: Int
    let requests: Int
    let firstUser: Int64
    let users: Int
    let readPercent: Int
    /// Reset every user to 0 before the run (through the server). Without
    /// it the counters must already be 0, e.g. set in the table directly so
    /// that the cache stays cold.
    var reset = true
    /// Read every user once before the clock starts, so a cache holds them all.
    var warmAllUsers = false
    /// Count failed requests and go on instead of stopping the run.
    var tolerateErrors = false
    var seed: UInt64 = 1

    private static let timeout = TimeAmount.seconds(30)

    func run() async throws -> MixedRunResult {
        let userIDs = (0..<users).map { firstUser + Int64($0) }
        if reset {
            for user in userIDs {
                try await send(.POST, "/reset?user_id=\(user)", expecting: .noContent)
            }
        }
        if warmAllUsers {
            for user in userIDs {
                try await send(.GET, "/count?user_id=\(user)", expecting: .ok)
            }
        }

        let gate = StartGate(participants: clients)
        let clock = ContinuousClock()
        var start = clock.now
        let stats = try await withThrowingTaskGroup(of: ClientStats.self) { group -> [ClientStats] in
            for index in 0..<clients {
                group.addTask {
                    let warmUp: (any Error)?
                    do {
                        try await send(.GET, "/count?user_id=\(firstUser)", expecting: .ok)
                        warmUp = nil
                    } catch {
                        warmUp = error
                    }
                    await gate.arriveAndWait()
                    if let warmUp {
                        throw warmUp
                    }
                    return try await runClient(index: index, clock: clock)
                }
            }
            await gate.allArrived()
            start = clock.now
            await gate.open()
            var all: [ClientStats] = []
            for try await stats in group {
                all.append(stats)
            }
            return all
        }
        let elapsed = start.duration(to: clock.now)
        var total = ClientStats()
        for client in stats {
            total.merge(client)
        }

        // The sum over the users the run touched. A failure here (the
        // cluster is still down) leaves it unknown.
        var finalSum: Int? = 0
        for user in total.acknowledgedPerUser.keys.sorted() {
            guard let body = try? await send(.GET, "/count?user_id=\(user)", expecting: .ok),
                  let value = Int(body.filter { !$0.isWhitespace })
            else {
                finalSum = nil
                break
            }
            finalSum? += value
        }
        return MixedRunResult(
            clients: clients,
            requestsPerClient: requests,
            users: users,
            readPercent: readPercent,
            elapsed: elapsed,
            stats: total,
            start: start,
            finalSum: finalSum
        )
    }

    private func runClient(index: Int, clock: ContinuousClock) async throws -> ClientStats {
        var random = SplitMix64(seed: seed &+ UInt64(index) &* 0x9E37_79B9_7F4A_7C15)
        var stats = ClientStats()
        stats.readLatencies.reserveCapacity(requests * readPercent / 100 + 16)
        stats.writeLatencies.reserveCapacity(requests - requests * readPercent / 100 + 16)
        for _ in 0..<requests {
            let user = firstUser + Int64(random.next() % UInt64(users))
            let isRead = Int(random.next() % 100) < readPercent
            let began = clock.now
            do {
                if isRead {
                    try await send(.GET, "/count?user_id=\(user)", expecting: .ok)
                    stats.readLatencies.append(began.duration(to: clock.now))
                } else {
                    try await send(.POST, "/inc?user_id=\(user)", expecting: .noContent)
                    stats.writeLatencies.append(began.duration(to: clock.now))
                    stats.acknowledgedPerUser[user, default: 0] += 1
                }
                stats.events.append(.init(at: clock.now, ok: true))
            } catch {
                guard tolerateErrors else { throw error }
                stats.errors += 1
                stats.events.append(.init(at: clock.now, ok: false))
                if !isRead {
                    // Read this user at the end too: the failed increment
                    // may still have been applied.
                    stats.acknowledgedPerUser[user, default: 0] += 0
                }
                try? await Task.sleep(for: .milliseconds(20))
            }
        }
        return stats
    }

    @discardableResult
    private func send(_ method: HTTPMethod, _ path: String, expecting status: HTTPResponseStatus) async throws -> String {
        var request = HTTPClientRequest(url: baseURL + path)
        request.method = method
        let response = try await client.execute(request, timeout: Self.timeout)
        let body = try await response.body.collect(upTo: 1 << 16)
        guard response.status == status else {
            throw LoadgenError(
                description: "\(method) \(path) returned \(response.status.code), expected \(status.code): \(String(buffer: body))"
            )
        }
        return String(buffer: body)
    }
}

/// What one client saw.
struct ClientStats: Sendable {
    struct Event: Sendable {
        var at: ContinuousClock.Instant
        var ok: Bool
    }

    var readLatencies: [Duration] = []
    var writeLatencies: [Duration] = []
    var errors = 0
    /// Acknowledged increments by user; every user an increment was sent
    /// for has a key, even if none was acknowledged.
    var acknowledgedPerUser: [Int64: Int] = [:]
    var events: [Event] = []

    mutating func merge(_ other: ClientStats) {
        readLatencies += other.readLatencies
        writeLatencies += other.writeLatencies
        errors += other.errors
        acknowledgedPerUser.merge(other.acknowledgedPerUser, uniquingKeysWith: +)
        events += other.events
    }
}

/// The outcome of a `MixedLoadRun`, printed as a CSV row.
struct MixedRunResult: Sendable {
    let clients: Int
    let requestsPerClient: Int
    let users: Int
    let readPercent: Int
    let elapsed: Duration
    let stats: ClientStats
    let start: ContinuousClock.Instant
    let finalSum: Int?

    var acknowledged: Int { stats.acknowledgedPerUser.values.reduce(0, +) }
    var reads: Int { stats.readLatencies.count }
    var operationsPerSecond: Double { Double(reads + acknowledged) / elapsed.inSeconds }
    /// Final counters minus acknowledged increments: negative means
    /// acknowledged increments were lost, positive that failed ones were
    /// applied anyway.
    var difference: Int? { finalSum.map { $0 - acknowledged } }
    var isCorrect: Bool { stats.errors == 0 && difference == 0 }

    static let csvHeader = "store,clients,requests_per_client,users,read_percent,seconds,ops_per_sec,reads,increments_acknowledged,errors,read_p50_ms,read_p99_ms,write_p50_ms,write_p99_ms,final_sum,difference"

    func csvRow(store: String) -> String {
        [
            store,
            String(clients),
            String(requestsPerClient),
            String(users),
            String(readPercent),
            decimalString(elapsed.inSeconds, fractionDigits: 4),
            decimalString(operationsPerSecond, fractionDigits: 1),
            String(reads),
            String(acknowledged),
            String(stats.errors),
            Self.percentile(stats.readLatencies, 0.50),
            Self.percentile(stats.readLatencies, 0.99),
            Self.percentile(stats.writeLatencies, 0.50),
            Self.percentile(stats.writeLatencies, 0.99),
            finalSum.map(String.init) ?? "",
            difference.map(String.init) ?? "",
        ].joined(separator: ",")
    }

    /// Requests that succeeded and failed per 100 ms, for a timeline.
    var timelineCSV: String {
        var buckets: [Int: (ok: Int, failed: Int)] = [:]
        for event in stats.events {
            let bucket = Int(start.duration(to: event.at).inSeconds * 10)
            buckets[bucket, default: (0, 0)].ok += event.ok ? 1 : 0
            buckets[bucket, default: (0, 0)].failed += event.ok ? 0 : 1
        }
        var lines = ["seconds,ok,failed"]
        for bucket in (buckets.keys.min() ?? 0)...(buckets.keys.max() ?? 0) {
            let counts = buckets[bucket] ?? (0, 0)
            lines.append("\(decimalString(Double(bucket) / 10, fractionDigits: 1)),\(counts.ok),\(counts.failed)")
        }
        return lines.joined(separator: "\n") + "\n"
    }

    private static func percentile(_ latencies: [Duration], _ fraction: Double) -> String {
        guard !latencies.isEmpty else { return "" }
        let sorted = latencies.sorted()
        let index = min(sorted.count - 1, Int((Double(sorted.count) * fraction).rounded(.down)))
        return decimalString(sorted[index].inSeconds * 1000, fractionDigits: 3)
    }
}

/// A small, fast, seedable generator (SplitMix64), so runs are repeatable.
struct SplitMix64: RandomNumberGenerator {
    private var state: UInt64

    init(seed: UInt64) {
        state = seed
    }

    mutating func next() -> UInt64 {
        state &+= 0x9E37_79B9_7F4A_7C15
        var z = state
        z = (z ^ (z >> 30)) &* 0xBF58_476D_1CE4_E5B9
        z = (z ^ (z >> 27)) &* 0x94D0_49BB_1331_11EB
        return z ^ (z >> 31)
    }
}
