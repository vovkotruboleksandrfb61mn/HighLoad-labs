import ArgumentParser
#if canImport(Glibc)
import Glibc
#endif
import CommandLineSupport
import AsyncHTTPClient
import NIOCore

@main
struct LoadgenCommand: AsyncParsableCommand {
    static let configuration = CommandConfiguration(
        commandName: "loadgen",
        abstract: "Drives N concurrent keep-alive clients against the counter and prints one CSV row.",
        discussion: """
            Calls POST /reset, lets every client open its connection, starts all \
            clients together, times N x requests GET /inc, then checks that \
            GET /count equals N x requests. Exits with status 2 if it does not. \
            With --user-id the counters are per user: POST /inc?user_id=N, and \
            the check is on the sum of GET /count?user_id=N over the users. \
            --users, --read-percent, --no-reset, --warm-all-users or \
            --tolerate-errors switch to the mixed run (Task Adv 1 extras): each \
            request picks one of --users users at random and reads it with \
            probability --read-percent, otherwise increments it; the row then \
            has read and write latencies, errors, and the final sum against the \
            acknowledged increments.
            """
    )

    @Option(help: "Number of concurrent clients, each with its own keep-alive connection.")
    var clients = 1

    @Option(help: "Requests per client.")
    var requests = 10_000

    @Option(help: "Base URL of the counter server.")
    var url = "http://127.0.0.1:21400"

    @Option(name: .customLong("store-label"), help: "Value of the CSV 'store' column.")
    var storeLabel = "unknown"

    @Option(name: .customLong("user-id"), help: "Increment the counter of this user with POST /inc?user_id=N instead of GET /inc.")
    var userID: Int64?

    @Flag(name: .customLong("distinct-users"), help: "With --user-id: client i increments user N + i instead of every client incrementing user N.")
    var distinctUsers = false

    @Option(help: "Mixed run: users the requests are spread over (from --user-id on).")
    var users = 1

    @Option(name: .customLong("read-percent"), help: "Mixed run: share of requests that are GET /count, 0-100.")
    var readPercent = 0

    @Flag(name: .customLong("no-reset"), help: "Mixed run: do not reset the users first; their counters must already be 0.")
    var noReset = false

    @Flag(name: .customLong("warm-all-users"), help: "Mixed run: read every user once before the clock starts.")
    var warmAllUsers = false

    @Flag(name: .customLong("tolerate-errors"), help: "Mixed run: count failed requests and go on.")
    var tolerateErrors = false

    @Option(help: "Mixed run: seed of the per-client random numbers.")
    var seed: UInt64 = 1

    @Option(name: .customLong("timeline-out"), help: "Mixed run: write succeeded and failed requests per 100 ms to this CSV file.")
    var timelineOut: String?

    private var isMixed: Bool {
        users > 1 || readPercent > 0 || noReset || warmAllUsers || tolerateErrors || timelineOut != nil
    }

    @Option(help: "HTTP client for the timed requests: ahc (AsyncHTTPClient) or nio (a channel handler per connection). Both send each client's requests one at a time over its own keep-alive connection.")
    var engine: LoadEngine = .ahc

    @Option(name: .customLong("event-loops"), help: "Event loop threads for --engine nio (default: one per core).")
    var eventLoops = System.coreCount

    @Flag(help: "Print the CSV header line before the row.")
    var header = false

    func validate() throws {
        guard clients > 0 else { throw ValidationError("--clients must be positive") }
        guard requests > 0 else { throw ValidationError("--requests must be positive") }
        guard eventLoops > 0 else { throw ValidationError("--event-loops must be positive") }
        if distinctUsers && userID == nil { throw ValidationError("--distinct-users needs --user-id") }
        guard users > 0 else { throw ValidationError("--users must be positive") }
        guard (0...100).contains(readPercent) else { throw ValidationError("--read-percent must be 0-100") }
        if isMixed {
            guard userID != nil else { throw ValidationError("the mixed run needs --user-id") }
            guard !distinctUsers, engine == .ahc else { throw ValidationError("the mixed run supports neither --distinct-users nor --engine nio") }
        }
    }

    func run() async throws {
        let baseURL = url.hasSuffix("/") ? String(url.dropLast()) : url
        let client = HTTPClient(
            eventLoopGroup: HTTPClient.defaultEventLoopGroup,
            configuration: .init(
                connectionPool: .init(
                    idleTimeout: .seconds(60),
                    concurrentHTTP1ConnectionsPerHostSoftLimit: clients
                )
            )
        )
        if isMixed {
            try await runMixed(client: client, baseURL: baseURL)
            return
        }
        let result: RunResult
        do {
            result = try await LoadRun(
                client: client,
                baseURL: baseURL,
                clients: clients,
                requests: requests,
                workload: Workload(firstUser: userID, distinctUsers: distinctUsers),
                engine: engine,
                eventLoops: eventLoops
            ).run()
        } catch {
            try? await client.shutdown()
            throw error
        }
        try await client.shutdown()

        if header {
            print(RunResult.csvHeader)
        }
        print(result.csvRow(store: storeLabel))
        if !result.isCorrect {
            printToStandardError("loadgen: expected \(result.expected), server counted \(result.finalValue)")
            throw ExitCode(2)
        }
    }
}

extension LoadgenCommand {
    private func runMixed(client: HTTPClient, baseURL: String) async throws {
        let result: MixedRunResult
        do {
            result = try await MixedLoadRun(
                client: client,
                baseURL: baseURL,
                clients: clients,
                requests: requests,
                firstUser: userID ?? 1,
                users: users,
                readPercent: readPercent,
                reset: !noReset,
                warmAllUsers: warmAllUsers,
                tolerateErrors: tolerateErrors,
                seed: seed
            ).run()
        } catch {
            try? await client.shutdown()
            throw error
        }
        try await client.shutdown()
        if let timelineOut {
            try result.timelineCSV.write(toFile: timelineOut)
        }
        if header {
            print(MixedRunResult.csvHeader)
        }
        print(result.csvRow(store: storeLabel))
        if !tolerateErrors && !result.isCorrect {
            printToStandardError("loadgen: \(result.acknowledged) increments acknowledged, counters sum to \(result.finalSum.map(String.init) ?? "unknown")")
            throw ExitCode(2)
        }
    }
}

extension String {
    /// Writes the string to `path`, replacing the file.
    fileprivate func write(toFile path: String) throws {
        guard let file = fopen(path, "w") else {
            throw LoadgenError(description: "cannot open \(path) for writing")
        }
        defer { fclose(file) }
        guard fputs(self, file) >= 0 else {
            throw LoadgenError(description: "cannot write \(path)")
        }
    }
}

extension LoadEngine: ExpressibleByArgument {}
