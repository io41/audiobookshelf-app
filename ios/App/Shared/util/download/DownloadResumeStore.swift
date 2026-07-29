//
//  DownloadResumeStore.swift
//  Audiobookshelf
//
//  Small file-backed store for URLSession resume data. Resume blobs can be several megabytes,
//  so they do not belong in Realm or UserDefaults.
//

import CryptoKit
import Foundation

enum DownloadRecoveryPolicy {
    static func monotonicBytes(existing: Double, reported: Int64) -> Double {
        max(existing, Double(reported))
    }

    static func isCompleteFile(actualSize: Int64?, expectedSize: Double) -> Bool {
        guard let actualSize, actualSize > 0 else { return false }
        return expectedSize <= 0 || actualSize == Int64(expectedSize)
    }
}

final class DownloadResumeStore {
    private let directory: URL
    private let lock = NSLock()

    init(directory: URL = FileManager.default.urls(for: .applicationSupportDirectory,
                                                    in: .userDomainMask)[0]
        .appendingPathComponent("AbsDownloaderResume", isDirectory: true)) {
        self.directory = directory
    }

    func save(_ data: Data, forPartId partId: String) throws {
        lock.lock()
        defer { lock.unlock() }
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        try data.write(to: fileURL(forPartId: partId), options: .atomic)
    }

    func data(forPartId partId: String) throws -> Data? {
        lock.lock()
        defer { lock.unlock() }
        let url = fileURL(forPartId: partId)
        guard FileManager.default.fileExists(atPath: url.path) else { return nil }
        return try Data(contentsOf: url)
    }

    func remove(forPartId partId: String) throws {
        lock.lock()
        defer { lock.unlock() }
        let url = fileURL(forPartId: partId)
        if FileManager.default.fileExists(atPath: url.path) {
            try FileManager.default.removeItem(at: url)
        }
    }

    private func fileURL(forPartId partId: String) -> URL {
        let digest = SHA256.hash(data: Data(partId.utf8)).map { String(format: "%02x", $0) }.joined()
        return directory.appendingPathComponent("\(digest).resume")
    }
}
