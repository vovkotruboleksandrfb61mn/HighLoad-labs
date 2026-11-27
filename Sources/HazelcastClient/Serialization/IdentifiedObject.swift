/// An object of a Java class that implements `IdentifiedDataSerializable`,
/// e.g. an `EntryProcessor` deployed on the members: the member finds the
/// class by (`factoryID`, `classID`) in its `DataSerializableFactory`.
///
/// `CONSTANT_TYPE_DATA_SERIALIZABLE` (-2): a header byte (1: identified),
/// the factory id and the class id as `int32` big-endian, then whatever the
/// class's `writeData` writes (`fields`, empty for a class without state).
public struct IdentifiedObject: HazelcastSerializable, Equatable {
    public var factoryID: Int32
    public var classID: Int32
    public var fields: [UInt8]

    public init(factoryID: Int32, classID: Int32, fields: [UInt8] = []) {
        self.factoryID = factoryID
        self.classID = classID
        self.fields = fields
    }

    public static var hazelcastTypeID: Int32 { -2 }

    private static let identifiedFlag: UInt8 = 1

    public func hazelcastPayload() -> [UInt8] {
        var bytes: [UInt8] = [Self.identifiedFlag]
        bytes.reserveCapacity(9 + fields.count)
        bytes.appendBigEndian(factoryID)
        bytes.appendBigEndian(classID)
        bytes.append(contentsOf: fields)
        return bytes
    }

    public init(hazelcastPayload payload: ArraySlice<UInt8>) throws(HazelcastError) {
        guard payload.count >= 9, payload[payload.startIndex] == Self.identifiedFlag else {
            throw .serialization("not an IdentifiedDataSerializable payload (\(payload.count) bytes)")
        }
        let body = payload.dropFirst()
        self.init(
            factoryID: body.readBigEndian(at: 0, as: Int32.self),
            classID: body.readBigEndian(at: 4, as: Int32.self),
            fields: Array(body.dropFirst(8))
        )
    }
}
