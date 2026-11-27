/// `Map.ExecuteOnKey` (0x012E00). Request: `threadId` (long); `name`,
/// `entryProcessor` (Data), `key` (Data). Response: what the processor
/// returned (Data?).
enum MapExecuteOnKeyCodec {
    static let requestType: Int32 = 0x012E00
    static let responseType: Int32 = 0x012E01

    private static let threadIDOffset = 0
    private static let fixedSize = threadIDOffset + ClientProtocol.int64Size

    static func encodeRequest(
        name: String,
        entryProcessor: HazelcastData,
        key: HazelcastData,
        threadID: Int64
    ) -> ClientMessage {
        var message = ClientMessage(requestType: requestType, fixedSize: fixedSize)
        message.setRequestInt64(threadID, at: threadIDOffset)
        message.append(string: name)
        message.append(data: entryProcessor)
        message.append(data: key)
        return message
    }

    static func decodeResponse(_ message: ClientMessage) throws(HazelcastError) -> HazelcastData? {
        var iterator = message.makeFrameIterator()
        _ = try iterator.initialFrame()
        return try iterator.nullableData()
    }
}
