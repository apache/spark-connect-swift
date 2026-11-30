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
import GRPCCore
import Synchronization

private final class ReattachableExecuteState: Sendable {
  private struct Progress {
    var lastResponseID: String? = nil
    var serverSideSessionID: String? = nil
    var responseCount = 0
    var resultComplete = false
  }

  private let progress = Mutex(Progress())

  func record(_ response: ExecutePlanResponse) throws {
    try progress.withLock { p in
      if let id = p.serverSideSessionID, id != response.serverSideSessionID {
        throw SparkConnectError.invalidState(
          SparkConnectError.Details(
            message:
              "Server side session ID changed. Create a new SparkSession to continue. "
              + "(Old: \(id), New: \(response.serverSideSessionID))"))
      }
      p.serverSideSessionID = response.serverSideSessionID
      p.lastResponseID = response.responseID
      p.responseCount += 1
      if case .resultComplete = response.responseType {
        p.resultComplete = true
      }
    }
  }

  var lastResponseID: String? { progress.withLock { $0.lastResponseID } }
  var responseCount: Int { progress.withLock { $0.responseCount } }
  var resultComplete: Bool { progress.withLock { $0.resultComplete } }
}

extension SparkConnectClient {
  static func getReattachableExecutePlanRequest(
    _ request: ExecutePlanRequest
  ) -> ExecutePlanRequest {
    var reattachableRequest = request
    var option = ExecutePlanRequest.RequestOption()
    var reattachOptions = ReattachOptions()
    reattachOptions.reattachable = true
    option.reattachOptions = reattachOptions
    reattachableRequest.requestOptions.append(option)
    return reattachableRequest
  }

  static func getReattachExecuteRequest(
    _ request: ExecutePlanRequest, _ lastResponseID: String?
  ) -> ReattachExecuteRequest {
    var reattach = ReattachExecuteRequest()
    reattach.sessionID = request.sessionID
    reattach.userContext = request.userContext
    reattach.operationID = request.operationID
    reattach.clientType = request.clientType
    if request.hasClientObservedServerSideSessionID {
      reattach.clientObservedServerSideSessionID = request.clientObservedServerSideSessionID
    }
    if let lastResponseID {
      reattach.lastResponseID = lastResponseID
    }
    return reattach
  }

  static func getReleaseAllRequest(_ request: ExecutePlanRequest) -> ReleaseExecuteRequest {
    var release = ReleaseExecuteRequest()
    release.sessionID = request.sessionID
    release.userContext = request.userContext
    release.operationID = request.operationID
    release.clientType = request.clientType
    if request.hasClientObservedServerSideSessionID {
      release.clientObservedServerSideSessionID = request.clientObservedServerSideSessionID
    }
    release.releaseAll = ReleaseExecuteRequest.ReleaseAll()
    return release
  }

  func executePlanWithReattach(
    _ request: ExecutePlanRequest,
    _ processResponse: @Sendable @escaping (ExecutePlanResponse) async throws -> Void
  ) async throws {
    let initialRequest = Self.getReattachableExecutePlanRequest(request)
    let state = ReattachableExecuteState()

    @Sendable func consume(
      _ response: GRPCCore.StreamingClientResponse<ExecutePlanResponse>
    ) async throws {
      for try await m in response.messages {
        try state.record(m)
        if !m.observedMetrics.isEmpty {
          await self.updateObservations(m.observedMetrics)
        }
        try await processResponse(m)
      }
    }

    var retryState = RetryPolicyState(.defaultPolicy)
    var responseCountAtLastError = 0
    var reattach = false
    while !state.resultComplete {
      do {
        try await withGPRC(retryable: false) { client in
          let service = SparkConnectService.Client(wrapping: client)
          if reattach {
            let reattachRequest =
              Self.getReattachExecuteRequest(initialRequest, state.lastResponseID)
            try await service.reattachExecute(reattachRequest, onResponse: consume)
          } else {
            try await service.executePlan(initialRequest, onResponse: consume)
          }
        }
        // When the stream ended gracefully without `ResultComplete`, the server has more
        // responses and the loop continues with `ReattachExecute`.
        reattach = true
      } catch {
        reattach = true
        let responseCount = state.responseCount
        if Self.isOperationOrSessionNotFound(error) {
          guard responseCount == 0 else {
            await releaseAll(initialRequest)
            throw SparkConnectError.invalidState(
              SparkConnectError.Details(
                message:
                  "OPERATION_NOT_FOUND on the server but responses were already received from it."))
          }
          // The initial `ExecutePlan` didn't reach the server. Start over with `ExecutePlan`.
          reattach = false
        } else if !RetryPolicy.canRetry(error) {
          await releaseAll(initialRequest)
          throw error
        }
        if responseCount > responseCountAtLastError {
          responseCountAtLastError = responseCount
          retryState = RetryPolicyState(.defaultPolicy)
        }
        guard !Task.isCancelled, let wait = retryState.nextAttempt(error) else {
          await releaseAll(initialRequest)
          throw error
        }
        try await Task.sleep(for: wait)
      }
    }
    await releaseAll(initialRequest)
  }

  /// Inform the server to release the operation of `request` after receiving all responses or
  /// giving up, ignoring failures because the server releases abandoned executions by itself.
  private func releaseAll(_ request: ExecutePlanRequest) async {
    try? await withGPRC(retryable: false) { client in
      let service = SparkConnectService.Client(wrapping: client)
      _ = try await service.releaseExecute(Self.getReleaseAllRequest(request))
    }
  }

  private static func isOperationOrSessionNotFound(_ error: Error) -> Bool {
    guard let error = error as? RPCError else { return false }
    return error.message.contains("INVALID_HANDLE.OPERATION_NOT_FOUND")
      || error.message.contains("INVALID_HANDLE.SESSION_NOT_FOUND")
  }
}
