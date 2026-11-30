//
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//  http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
//

#if canImport(FoundationEssentials)
import FoundationEssentials
#else
import Foundation
#endif

enum ConvertToArrow {
  private static let timePrecisionKey = "SPARK::time::precision"

  private static let timestampNanosPrecisionKey = "SPARK::timestampNanos::precision"

  static func toArrowIPCStream(_ data: [[Sendable?]], _ schema: ProtoStructType) throws -> Data {
    for row in data where row.count != schema.fields.count {
      throw SparkConnectError.InvalidArgument
    }
    let batchBuilder = RecordBatch.Builder()
    for (i, field) in schema.fields.enumerated() {
      let column = data.map { $0[i] }
      let holder = try toArrowColumn(column, field.dataType)
      batchBuilder.addColumn(
        ArrowField(
          field.name, type: holder.type, isNullable: field.nullable,
          metadata: metadata(field.dataType)), arrowArray: holder)
    }
    switch batchBuilder.finish() {
    case .success(let batch):
      let batches = [RecordBatch(batch.schema, columns: batch.columns, length: UInt(data.count))]
      switch ArrowWriter().writeStreaming(
        ArrowWriter.Info(.recordbatch, schema: batch.schema, batches: batches))
      {
      case .success(let ipcStream):
        return ipcStream
      case .failure:
        throw SparkConnectError.InvalidArrowData
      }
    case .failure:
      throw SparkConnectError.InvalidArrowData
    }
  }

  private static func metadata(_ dataType: ProtoDataType) -> [String: String]? {
    switch dataType.kind {
    case .time(let time) where time.hasPrecision:
      return [timePrecisionKey: String(time.precision)]
    case .timestampNtzNanos(let timestamp) where timestamp.hasPrecision:
      return [timestampNanosPrecisionKey: String(timestamp.precision)]
    case .timestampLtzNanos(let timestamp) where timestamp.hasPrecision:
      return [timestampNanosPrecisionKey: String(timestamp.precision)]
    default:
      return nil
    }
  }

  private static func toArrowColumn(_ column: [Sendable?], _ dataType: ProtoDataType) throws
    -> ArrowArrayHolder
  {
    switch dataType.kind {
    case .boolean:
      return try fill(ArrowArrayBuilders.loadBoolArrayBuilder(), column) { $0 as? Bool }
    case .byte:
      return try fill(ArrowArrayBuilders.loadNumberArrayBuilder() as NumberArrayBuilder<Int8>,
        column) { toInt64($0).flatMap { Int8(exactly: $0) } }
    case .short:
      return try fill(ArrowArrayBuilders.loadNumberArrayBuilder() as NumberArrayBuilder<Int16>,
        column) { toInt64($0).flatMap { Int16(exactly: $0) } }
    case .integer:
      return try fill(ArrowArrayBuilders.loadNumberArrayBuilder() as NumberArrayBuilder<Int32>,
        column) { toInt64($0).flatMap { Int32(exactly: $0) } }
    case .long:
      return try fill(ArrowArrayBuilders.loadNumberArrayBuilder() as NumberArrayBuilder<Int64>,
        column) { toInt64($0) }
    case .float:
      return try fill(ArrowArrayBuilders.loadNumberArrayBuilder() as NumberArrayBuilder<Float>,
        column) { $0 as? Float }
    case .double:
      return try fill(ArrowArrayBuilders.loadNumberArrayBuilder() as NumberArrayBuilder<Double>,
        column) { ($0 as? Double) ?? ($0 as? Float).map(Double.init) }
    case .decimal(let decimal):
      return try fill(
        ArrowArrayBuilders.loadDecimal128ArrayBuilder(decimal.precision, decimal.scale), column
      ) { ($0 as? Decimal) ?? toInt64($0).map { Decimal($0) } }
    case .string:
      return try fill(ArrowArrayBuilders.loadStringArrayBuilder(), column) { $0 as? String }
    case .binary:
      return try fill(ArrowArrayBuilders.loadBinaryArrayBuilder(), column) { $0 as? Data }
    case .date:
      return try fill(ArrowArrayBuilders.loadDate32ArrayBuilder(), column) { $0 as? Date }
    case .timestamp:
      return try fill(
        ArrowArrayBuilders.loadTimestampArrayBuilder(.microseconds, timezone: "UTC"), column
      ) { ($0 as? Date).map { Int64(($0.timeIntervalSince1970 * 1_000_000).rounded()) } }
    case .timestampNtzNanos:
      return try fill(ArrowArrayBuilders.loadTimestampArrayBuilder(.nanoseconds), column) {
        ($0 as? TimestampNanos).flatMap(toEpochNanos)
      }
    case .timestampLtzNanos:
      return try fill(
        ArrowArrayBuilders.loadTimestampArrayBuilder(.nanoseconds, timezone: "UTC"), column
      ) { ($0 as? TimestampNanos).flatMap(toEpochNanos) }
    case .time:
      return try fill(ArrowArrayBuilders.loadTime64ArrayBuilder(.nanoseconds), column) {
        ($0 as? LocalTime)?.nanoOfDay
      }
    default:
      throw SparkConnectError.InvalidType
    }
  }

  private static func fill<T, U>(
    _ builder: ArrowArrayBuilder<T, U>, _ column: [Sendable?],
    _ convert: (Sendable) -> T.ItemType?
  ) throws -> ArrowArrayHolder {
    for value in column {
      if let value {
        guard let converted = convert(value) else {
          throw SparkConnectError.InvalidType
        }
        builder.append(converted)
      } else {
        builder.append(nil)
      }
    }
    return try builder.toHolder()
  }

  private static func toEpochNanos(_ value: TimestampNanos) -> Int64? {
    let (micros, overflow) = value.epochMicros.multipliedReportingOverflow(by: 1_000)
    guard !overflow else { return nil }
    let (nanos, overflow2) = micros.addingReportingOverflow(Int64(value.nanosWithinMicro))
    return overflow2 ? nil : nanos
  }

  private static func toInt64(_ value: Sendable) -> Int64? {
    switch value {
    case let v as Int: return Int64(v)
    case let v as Int8: return Int64(v)
    case let v as Int16: return Int64(v)
    case let v as Int32: return Int64(v)
    case let v as Int64: return v
    default: return nil
    }
  }
}
