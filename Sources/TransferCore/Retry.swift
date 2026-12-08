import Synchronization

/// A database step that gave no answer within its time limit.
public struct StepTimeout: Error, CustomStringConvertible {
    public var limit: Duration
    public var description: String { "no answer within \(limit)" }
}

/// Runs `operation` until it succeeds: a database that was killed comes
/// back, and the transfer must go on by itself. Each attempt gets `timeout`
/// (see `withTimeout`); the pause between attempts doubles from `initial`
/// up to `maximum`; `onError` sees every failure.
func retryForever<Value: Sendable>(
    timeout: Duration = .seconds(10),
    initial: Duration = .milliseconds(20),
    maximum: Duration = .seconds(1),
    onError: (any Error) -> Void = { _ in },
    _ operation: @escaping @Sendable () async throws -> Value
) async throws -> Value {
    var pause = initial
    while true {
        do {
            return try await withTimeout(timeout, operation)
        } catch is CancellationError {
            throw CancellationError()
        } catch {
            onError(error)
            try await Task.sleep(for: pause)
            pause = min(pause * 2, maximum)
        }
    }
}

/// Runs `operation` in its own task and gives up on it after `limit`.
///
/// A request in flight when its server was killed can wait forever on a
/// connection that never reports the failure (seen with database B under
/// SIGKILL). Cancelling it is not enough, because a call that ignores
/// cancellation would keep a task group waiting; so the operation runs as an
/// unstructured task that is cancelled and left behind. That is safe for the
/// transfer steps: a late credit or done-mark is idempotent, and a late
/// debit is just another pending transfer for recovery.
func withTimeout<Value: Sendable>(
    _ limit: Duration,
    _ operation: @escaping @Sendable () async throws -> Value
) async throws -> Value {
    let finished = Mutex(false)
    return try await withCheckedThrowingContinuation { continuation in
        // Resumes the continuation the first time only.
        let finish: @Sendable (Result<Value, any Error>) -> Bool = { result in
            let first = finished.withLock { done in
                defer { done = true }
                return !done
            }
            if first {
                continuation.resume(with: result)
            }
            return first
        }
        let work = Task {
            do {
                _ = finish(.success(try await operation()))
            } catch {
                _ = finish(.failure(error))
            }
        }
        Task {
            try? await Task.sleep(for: limit)
            if finish(.failure(StepTimeout(limit: limit))) {
                work.cancel()
            }
        }
    }
}

/// `withTimeout` for the command-line tools.
public func withTimeoutPublic<Value: Sendable>(
    _ limit: Duration,
    _ operation: @escaping @Sendable () async throws -> Value
) async throws -> Value {
    try await withTimeout(limit, operation)
}
