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

/// Utility functions like `org.apache.spark.util.SparkFileUtils`.
public enum SparkFileUtils {

  static func resolveURL(_ path: String) -> URL? {
    if let url = URL(string: path) {
      if url.scheme != nil {
        return url.absoluteURL
      }

      if let fragment = url.fragment {
        var components = URLComponents()
        components.scheme = "file"
        components.path = expandingTildeInPath(path)
        components.fragment = fragment
        return components.url?.absoluteURL
      }
    }
    return URL(fileURLWithPath: expandingTildeInPath(path)).absoluteURL
  }

  private static func expandingTildeInPath(_ path: String) -> String {
    guard path.hasPrefix("~") else { return path }
    let homeDir = URL.homeDirectory.path
    if path == "~" {
      return homeDir
    }
    if path.hasPrefix("~/") {
      return homeDir + path.dropFirst(1)
    }
    return path
  }

  static func recursiveList(directory: URL) -> [URL] {
    let fileManager = FileManager.default
    var results: [URL] = []
    if let enumerator = fileManager.enumerator(at: directory, includingPropertiesForKeys: nil) {
      for case let fileURL as URL in enumerator {
        results.append(fileURL)
      }
    }
    return results
  }

  @discardableResult
  static func createDirectory(at url: URL) -> Bool {
    let fileManager = FileManager.default
    do {
      try fileManager.createDirectory(at: url, withIntermediateDirectories: true)
      let values = try url.resourceValues(forKeys: [.isDirectoryKey])
      return values.isDirectory == true
    } catch {
      print("Failed to create directory: \(url.path), error: \(error)")
      return false
    }
  }

  static func createDirectory(root: String, namePrefix: String = "spark") -> URL {
    let tempDir = URL(fileURLWithPath: root).appendingPathComponent(
      "\(namePrefix)-\(UUID().uuidString)")
    createDirectory(at: tempDir)
    return tempDir
  }

  static func createTempDir() -> URL {
    let dir = createDirectory(root: FileManager.default.temporaryDirectory.path, namePrefix: "spark")

    return dir
  }

  static func deleteRecursively(_ url: URL) throws {
    let fileManager = FileManager.default
    if fileManager.fileExists(atPath: url.path) {
      try fileManager.removeItem(at: url)
    } else {
      throw SparkConnectError.InvalidArgument
    }
  }
}
