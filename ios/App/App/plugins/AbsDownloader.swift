//
//  AbsDownloader.swift
//  App
//
//  Created by advplyr on 5/13/22.
//

import Foundation
import Capacitor
import RealmSwift

@objc(AbsDownloader)
public class AbsDownloader: CAPPlugin, CAPBridgedPlugin, URLSessionDownloadDelegate {
    public var identifier = "AbsDownloaderPlugin"
    public var jsName = "AbsDownloader"
    public let pluginMethods: [CAPPluginMethod] = [
        CAPPluginMethod(name: "downloadLibraryItem", returnType: CAPPluginReturnPromise)
    ]
    
    static let downloadsDirectory = FileManager.default.urls(for: .documentDirectory, in: .userDomainMask)[0]
    
    private lazy var session: URLSession = {
        let config = URLSessionConfiguration.background(withIdentifier: "AbsDownloader")
        config.waitsForConnectivity = true
        config.sessionSendsLaunchEvents = true
        config.isDiscretionary = false
        let queue = OperationQueue()
        queue.maxConcurrentOperationCount = 5
        return URLSession(configuration: config, delegate: self, delegateQueue: queue)
    }()
    private let progressStatusQueue = DispatchQueue(label: "progress-status-queue", attributes: .concurrent)
    private var downloadItemProgress = [String: DownloadItem]()
    private var monitoringProgressTimer: Timer?

    // Download queue management
    private let downloadQueueLock = NSLock()
    private var pendingDownloadTasks: [QueuedDownload] = []
    private var activeDownloadTasks: Set<String> = [] // Track active task IDs
    private var ignoredTaskIdentifiers: Set<Int> = []
    private var currentTaskIdentifierByPartId: [String: Int] = [:]
    private var lastProgressUpdateAt: [String: TimeInterval] = [:]
    private var finalizingDownloadItems: Set<String> = []
    private let resumeStore = DownloadResumeStore()
    private let maxResumeAttempts = 3
    private let maxConcurrentDownloads = 3
    private let progressUpdateInterval: TimeInterval = 0.25
    private let startupReconciliation: DispatchGroup = {
        let group = DispatchGroup()
        group.enter()
        return group
    }()
    
    
    // MARK: - Download Queue Management

    private func startNextDownloadInQueue() {
        downloadQueueLock.lock()
        defer { downloadQueueLock.unlock() }

        // Start downloads up to the max concurrent limit
        while activeDownloadTasks.count < maxConcurrentDownloads && !pendingDownloadTasks.isEmpty {
            let nextTask = pendingDownloadTasks.removeFirst()
            activeDownloadTasks.insert(nextTask.partId)
            AbsLogger.info(message: "Starting download for \(nextTask.filename) (\(activeDownloadTasks.count)/\(maxConcurrentDownloads) active, \(pendingDownloadTasks.count) pending)")
            nextTask.task.resume()
        }
    }

    private func markDownloadTaskCompleted(_ taskId: String) {
        downloadQueueLock.lock()
        activeDownloadTasks.remove(taskId)
        lastProgressUpdateAt.removeValue(forKey: taskId)
        downloadQueueLock.unlock()

        // Try to start the next download
        startNextDownloadInQueue()
    }

    public override func load() {
        let startupReconciliation = startupReconciliation
        session.getAllTasks { [weak self] tasks in
            defer { startupReconciliation.leave() }
            guard let self = self else { return }
            var adoptedPartIds = Set<String>()

            for task in tasks {
                guard let downloadTask = task as? URLSessionDownloadTask,
                      let partId = task.taskDescription,
                      let currentURL = self.currentDownloadURL(forPartId: partId),
                      task.originalRequest?.url == currentURL,
                      task.state == .running || task.state == .suspended,
                      !adoptedPartIds.contains(partId) else {
                    self.downloadQueueLock.lock()
                    self.ignoredTaskIdentifiers.insert(task.taskIdentifier)
                    self.downloadQueueLock.unlock()
                    task.cancel()
                    continue
                }

                self.downloadQueueLock.lock()
                self.activeDownloadTasks.insert(partId)
                self.currentTaskIdentifierByPartId[partId] = downloadTask.taskIdentifier
                self.downloadQueueLock.unlock()
                adoptedPartIds.insert(partId)
                if downloadTask.state == .suspended { downloadTask.resume() }
            }

            self.reconcilePersistedDownloads(adoptedPartIds: adoptedPartIds)
        }
    }

    private func reconcilePersistedDownloads(adoptedPartIds: Set<String>) {
        guard let realm = try? Realm() else { return }
        realm.refresh()
        let items = Array(realm.objects(DownloadItem.self))
        var queued: [QueuedDownload] = []

        for item in items {
            for part in item.downloadItemParts {
                if destinationContainsCompleteFile(part) {
                    if !part.completed || !part.moved || part.failed {
                        try? realm.write {
                            part.bytesDownloaded = part.fileSize
                            part.progress = 100
                            part.completed = true
                            part.moved = true
                            part.failed = false
                        }
                    }
                    continue
                }

                if part.completed && !part.failed {
                    try? realm.write {
                        part.completed = false
                        part.moved = false
                    }
                }

                guard !part.completed && !adoptedPartIds.contains(part.id) else { continue }
                guard let currentURL = currentDownloadURL(forPartId: part.id) else {
                    try? realm.write {
                        part.completed = true
                        part.failed = true
                    }
                    continue
                }

                let task = resumableTask(partId: part.id, currentURL: currentURL)
                task.taskDescription = part.id
                queued.append(QueuedDownload(partId: part.id,
                                             filename: part.filename ?? part.id,
                                             task: task))
            }

            try? notifyListeners("onDownloadItem", data: item.asDictionary(), retainUntilConsumed: true)

            let frozen = item.freeze()
            progressStatusQueue.async(flags: .barrier) {
                if let itemId = frozen.id { self.downloadItemProgress[itemId] = frozen }
            }
        }

        if !queued.isEmpty {
            downloadQueueLock.lock()
            for queuedTask in queued {
                currentTaskIdentifierByPartId[queuedTask.partId] = queuedTask.task.taskIdentifier
            }
            pendingDownloadTasks.append(contentsOf: queued)
            downloadQueueLock.unlock()
            AbsLogger.info(message: "Reconciled \(adoptedPartIds.count) active and \(queued.count) resumable download part(s)")
            startNextDownloadInQueue()
        }
        if !items.isEmpty { notifyDownloadProgress() }
    }

    private func resumableTask(partId: String, currentURL: URL) -> URLSessionDownloadTask {
        if let data = try? resumeStore.data(forPartId: partId) {
            let task = session.downloadTask(withResumeData: data)
            if task.originalRequest?.url == currentURL {
                return task
            }
            task.cancel()
            try? resumeStore.remove(forPartId: partId)
        }
        return session.downloadTask(with: currentURL)
    }

    private func currentDownloadURL(forPartId partId: String) -> URL? {
        guard let item = Database.shared.getDownloadItem(downloadItemPartId: partId),
              let part = item.downloadItemParts.first(where: { $0.id == partId }),
              let config = Database.shared.getServerConnectionConfigs().first(where: {
                  $0.id == item.serverConnectionConfigId && $0.userId == item.serverUserId
              }) else { return nil }

        let path: String
        if let serverPath = part.serverPath, serverPath.hasPrefix("/") {
            path = serverPath
        } else if let storedURL = part.downloadURL {
            path = storedURL.path
        } else {
            return nil
        }

        var value = "\(config.address.trimmingCharacters(in: CharacterSet(charactersIn: "/")))\(path)?token=\(config.token)"
        if path.hasSuffix("/cover") { value += "&format=jpeg" }
        return URL(string: value)
    }

    private func destinationContainsCompleteFile(_ part: DownloadItemPart) -> Bool {
        guard let destinationURL = part.destinationURL,
              let attributes = try? FileManager.default.attributesOfItem(atPath: destinationURL.path),
              let size = attributes[.size] as? NSNumber else { return false }
        return DownloadRecoveryPolicy.isCompleteFile(actualSize: size.int64Value,
                                                     expectedSize: part.fileSize)
    }

    private func shouldProcessProgress(forPartId partId: String) -> Bool {
        let now = ProcessInfo.processInfo.systemUptime
        downloadQueueLock.lock()
        defer { downloadQueueLock.unlock() }
        let previous = lastProgressUpdateAt[partId] ?? 0
        guard now - previous >= progressUpdateInterval else { return false }
        lastProgressUpdateAt[partId] = now
        return true
    }

    private func isRecoverableInterruption(_ error: NSError) -> Bool {
        guard error.domain == NSURLErrorDomain else { return false }
        return [NSURLErrorTimedOut, NSURLErrorNetworkConnectionLost, NSURLErrorNotConnectedToInternet,
                NSURLErrorCannotConnectToHost, NSURLErrorCannotFindHost, NSURLErrorDNSLookupFailed,
                NSURLErrorResourceUnavailable, NSURLErrorInternationalRoamingOff,
                NSURLErrorDataNotAllowed, NSURLErrorCancelled].contains(error.code)
    }

    private func isCurrentTask(_ task: URLSessionTask, partId: String) -> Bool {
        downloadQueueLock.lock()
        defer { downloadQueueLock.unlock() }
        return !ignoredTaskIdentifiers.contains(task.taskIdentifier)
            && currentTaskIdentifierByPartId[partId] == task.taskIdentifier
    }

    private func clearCurrentTask(_ task: URLSessionTask, partId: String) {
        downloadQueueLock.lock()
        if currentTaskIdentifierByPartId[partId] == task.taskIdentifier {
            currentTaskIdentifierByPartId.removeValue(forKey: partId)
        }
        downloadQueueLock.unlock()
    }


    // MARK: - Progress handling

    public func urlSession(_ session: URLSession, downloadTask: URLSessionDownloadTask, didFinishDownloadingTo location: URL) {
        guard let partId = downloadTask.taskDescription,
              isCurrentTask(downloadTask, partId: partId) else { return }
        handleDownloadTaskUpdate(downloadTask: downloadTask) { downloadItem, downloadItemPart in
            let realm = try Realm()
            let partId = downloadItemPart.id

            // Get fresh reference to the object in this realm
            guard let liveDownloadItemPart = realm.object(ofType: DownloadItemPart.self, forPrimaryKey: partId) else {
                throw LibraryItemDownloadError.downloadItemPartNotFound
            }

            do {
                // A background-session temporary file is ephemeral. Move it first, validate the
                // durable destination, then publish completion in Realm.
                guard let destinationUrl = liveDownloadItemPart.destinationURL else {
                    throw LibraryItemDownloadError.downloadItemPartDestinationUrlNotDefined
                }

                if !self.destinationContainsCompleteFile(liveDownloadItemPart) {
                    try? FileManager.default.removeItem(at: destinationUrl)
                    try FileManager.default.moveItem(at: location, to: destinationUrl)
                }
                guard self.destinationContainsCompleteFile(liveDownloadItemPart) else {
                    throw LibraryItemDownloadError.downloadedFileSizeMismatch
                }

                try realm.write {
                    liveDownloadItemPart.bytesDownloaded = liveDownloadItemPart.fileSize
                    liveDownloadItemPart.progress = 100
                    liveDownloadItemPart.completed = true
                    liveDownloadItemPart.moved = true
                    liveDownloadItemPart.failed = false
                }
            } catch {
                try? realm.write {
                    liveDownloadItemPart.completed = true
                    liveDownloadItemPart.moved = false
                    liveDownloadItemPart.failed = true
                }
                throw error
            }
        }
    }
    
    public func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
        guard let partId = task.taskDescription else { return }
        downloadQueueLock.lock()
        let ignored = ignoredTaskIdentifiers.remove(task.taskIdentifier) != nil
        let current = currentTaskIdentifierByPartId[partId] == task.taskIdentifier
        downloadQueueLock.unlock()
        if ignored || !current { return }

        if let error = error as NSError? {
            let attempts = Database.shared.getDownloadItem(downloadItemPartId: partId)?
                .downloadItemParts.first(where: { $0.id == partId })?.resumeAttempts ?? maxResumeAttempts

            if isRecoverableInterruption(error),
               attempts < maxResumeAttempts,
               let currentURL = currentDownloadURL(forPartId: partId) {
                do {
                    if let resumeData = error.userInfo[NSURLSessionDownloadTaskResumeData] as? Data {
                        try resumeStore.save(resumeData, forPartId: partId)
                    } else {
                        try? resumeStore.remove(forPartId: partId)
                        if let realm = try? Realm(),
                           let livePart = realm.object(ofType: DownloadItemPart.self, forPrimaryKey: partId) {
                            try? realm.write {
                                livePart.bytesDownloaded = 0
                                livePart.progress = 0
                            }
                        }
                    }

                    let resumed = resumableTask(partId: partId, currentURL: currentURL)
                    resumed.taskDescription = partId
                    let realm = try Realm()
                    guard let livePart = realm.object(ofType: DownloadItemPart.self, forPrimaryKey: partId) else {
                        throw LibraryItemDownloadError.downloadItemPartNotFound
                    }
                    try realm.write { livePart.resumeAttempts = attempts + 1 }
                    downloadQueueLock.lock()
                    currentTaskIdentifierByPartId[partId] = resumed.taskIdentifier
                    pendingDownloadTasks.append(QueuedDownload(partId: partId,
                                                               filename: partId,
                                                               task: resumed))
                    downloadQueueLock.unlock()
                    markDownloadTaskCompleted(partId)
                    return
                } catch {
                    AbsLogger.error(message: "Failed to persist resume data for \(partId)", error: error)
                }
            }

            handleDownloadTaskUpdate(downloadTask: task) { _, downloadItemPart in
                let realm = try Realm()
                guard let livePart = realm.object(ofType: DownloadItemPart.self,
                                                  forPrimaryKey: downloadItemPart.id) else {
                    throw LibraryItemDownloadError.downloadItemPartNotFound
                }
                try realm.write {
                    livePart.completed = true
                    livePart.failed = true
                }
                throw error
            }
        } else {
            try? resumeStore.remove(forPartId: partId)
        }

        markDownloadTaskCompleted(partId)
        clearCurrentTask(task, partId: partId)
    }
    
    public func urlSession(_ session: URLSession, downloadTask: URLSessionDownloadTask, didWriteData bytesWritten: Int64, totalBytesWritten: Int64, totalBytesExpectedToWrite: Int64) {
        guard let partId = downloadTask.taskDescription,
              isCurrentTask(downloadTask, partId: partId),
              shouldProcessProgress(forPartId: partId) else { return }

        handleDownloadTaskUpdate(downloadTask: downloadTask) { downloadItem, downloadItemPart in
            let realm = try Realm()
            guard let liveDownloadItemPart = realm.object(ofType: DownloadItemPart.self,
                                                          forPrimaryKey: downloadItemPart.id) else {
                throw LibraryItemDownloadError.downloadItemPartNotFound
            }

            let downloaded = DownloadRecoveryPolicy.monotonicBytes(
                existing: liveDownloadItemPart.bytesDownloaded,
                reported: totalBytesWritten
            )
            let expected = liveDownloadItemPart.fileSize > 0
                ? liveDownloadItemPart.fileSize
                : Double(totalBytesExpectedToWrite)
            guard expected > 0 else { return }
            let percentDownloaded = min(100, (downloaded / expected) * 100)

            try realm.write {
                liveDownloadItemPart.bytesDownloaded = downloaded
                liveDownloadItemPart.progress = percentDownloaded
            }
        }
    }
    
    // Called when downloads are complete on the background thread
    public func urlSessionDidFinishEvents(forBackgroundURLSession session: URLSession) {
        DispatchQueue.main.async {
            guard let appDelegate = UIApplication.shared.delegate as? AppDelegate else { return }
            let completion = appDelegate.backgroundCompletionHandler
            appDelegate.backgroundCompletionHandler = nil
            completion?()
        }
    }
    
    private func handleDownloadTaskUpdate(downloadTask: URLSessionTask, progressHandler: DownloadProgressHandler) {
        do {
            guard let downloadItemPartId = downloadTask.taskDescription else { throw LibraryItemDownloadError.noTaskDescription }
            // Find the download item
            let downloadItem = Database.shared.getDownloadItem(downloadItemPartId: downloadItemPartId)
            guard var downloadItem = downloadItem else { throw LibraryItemDownloadError.downloadItemNotFound }
        
            // Find the download item part
            let part = downloadItem.downloadItemParts.first(where: { $0.id == downloadItemPartId })
            guard let part = part else { throw LibraryItemDownloadError.downloadItemPartNotFound }
            
            // Call the progress handler
            do {
                try progressHandler(downloadItem, part)
                try? self.notifyListeners("onDownloadItemPartUpdate", data: part.asDictionary())
            } catch {
                AbsLogger.error(message: "Error while processing progress")
                debugPrint(error)
            }
            
            // Update the progress
            downloadItem = downloadItem.freeze()
            self.progressStatusQueue.async(flags: .barrier) {
                self.downloadItemProgress.updateValue(downloadItem, forKey: downloadItem.id!)
            }
            self.notifyDownloadProgress()
        } catch {
            AbsLogger.error(message: "DownloadItemError")
            debugPrint(error)
        }
    }
    
    // We want to handle updating the UI in the background and throttled so we don't overload the UI with progress updates
    private func notifyDownloadProgress() {
        guard !(self.monitoringProgressTimer?.isValid ?? false) else { return }
        DispatchQueue.runOnMainQueue {
            self.monitoringProgressTimer = Timer.scheduledTimer(withTimeInterval: 0.2, repeats: true, block: { [unowned self] t in
                    // Fetch active downloads in a thread-safe way
                    func fetchActiveDownloads() -> [String: DownloadItem]? {
                        self.progressStatusQueue.sync {
                            let activeDownloads = self.downloadItemProgress
                            if activeDownloads.isEmpty {
                                t.invalidate()
                            }
                            return activeDownloads
                        }
                    }
                    
                    // Remove a completed download item in a thread-safe way
                    func handleDoneDownloadItem(_ item: DownloadItem) {
                        guard let itemId = item.id else { return }
                        self.downloadQueueLock.lock()
                        let alreadyFinalizing = self.finalizingDownloadItems.contains(itemId)
                        if !alreadyFinalizing { self.finalizingDownloadItems.insert(itemId) }
                        self.downloadQueueLock.unlock()
                        guard !alreadyFinalizing else { return }

                        self.handleDownloadTaskCompleteFromDownloadItem(item) { finalized in
                            self.progressStatusQueue.async(flags: .barrier) {
                                self.downloadItemProgress.removeValue(forKey: itemId)
                            }
                            self.downloadQueueLock.lock()
                            self.finalizingDownloadItems.remove(itemId)
                            self.downloadQueueLock.unlock()
                            guard finalized else { return }
                            if let item = Database.shared.getDownloadItem(downloadItemId: itemId) {
                                try? item.delete()
                            }
                        }
                    }
                    
                    // Check for items done downloading
                    if let activeDownloads = fetchActiveDownloads() {
                        for item in activeDownloads.values {
                            if item.isDoneDownloading() { handleDoneDownloadItem(item) }
                        }
                    }
            })
        }
    }
    
    private func handleDownloadTaskCompleteFromDownloadItem(_ downloadItem: DownloadItem,
                                                            completion: @escaping (Bool) -> Void) {
        var statusNotification = [String: Any]()
        statusNotification["libraryItemId"] = downloadItem.libraryItemId
        statusNotification["downloadItemId"] = downloadItem.id

        guard downloadItem.didDownloadSuccessfully() else {
            notifyListeners("onItemDownloadComplete", data: statusNotification)
            completion(false)
            return
        }

        do {
            guard let libraryItemId = downloadItem.libraryItemId,
                  let mediaType = downloadItem.mediaType,
                  let media = MediaType.detachCopy(of: downloadItem.media),
                  let ownerConfig = Database.shared.getServerConnectionConfigs().first(where: {
                      $0.id == downloadItem.serverConnectionConfigId && $0.userId == downloadItem.serverUserId
                  }) else {
                throw LibraryItemDownloadError.libraryItemNotFound
            }

            // DownloadItem already persists the media and progress snapshot required to create
            // the local item. Finalization must not depend on a fresh server round trip.
            let libraryItem = LibraryItem()
            libraryItem.id = libraryItemId
            libraryItem.mediaType = mediaType
            libraryItem.media = media
            libraryItem.userMediaProgress = MediaProgress.detachCopy(of: downloadItem.userMediaProgress)
            let owner = DownloadOwner(ownerConfig)
            let localDirectory = libraryItemId
            var coverFile: String?

            let files = try downloadItem.downloadItemParts.map { part -> LocalFile in
                guard destinationContainsCompleteFile(part),
                      let filename = part.filename,
                      let destinationUri = part.destinationUri,
                      let destinationURL = part.destinationURL else {
                    throw LibraryItemDownloadError.failedDownload
                }
                var mimeType = part.mimeType()
                if filename == "cover.jpg" {
                    coverFile = destinationUri
                    mimeType = "image/jpg"
                }
                guard let mimeType = mimeType else { throw LibraryItemDownloadError.noMetadata }
                return LocalFile(libraryItemId, filename, mimeType, destinationUri,
                                 fileSize: Int(destinationURL.fileSize))
            }

            var localLibraryItem = Database.shared.getLocalLibraryItem(byServerLibraryItemId: libraryItemId)
            if let existing = localLibraryItem, existing.isPodcast {
                if existing.getPodcastEpisode(episodeId: downloadItem.episodeId) == nil {
                    let realm = try Realm()
                    try realm.write { try existing.addFiles(files, item: libraryItem) }
                }
            } else {
                let newLocalItem = LocalLibraryItem(libraryItem, localUrl: localDirectory,
                                                    server: owner.asServerConfig(), files: files,
                                                    coverPath: coverFile)
                try Database.shared.saveLocalLibraryItem(localLibraryItem: newLocalItem)
                localLibraryItem = newLocalItem
            }

            guard let persistedLocalLibraryItem = Database.shared.getLocalLibraryItem(byServerLibraryItemId: libraryItemId) else {
                throw LibraryItemDownloadError.libraryItemNotFound
            }
            localLibraryItem = persistedLocalLibraryItem
            statusNotification["localLibraryItem"] = try persistedLocalLibraryItem.asDictionary()

            if let progress = libraryItem.userMediaProgress {
                let episode = libraryItem.media?.episodes.first(where: { $0.id == downloadItem.episodeId })
                let localMediaProgress = LocalMediaProgress(localLibraryItem: persistedLocalLibraryItem,
                                                            episode: episode, progress: progress)
                try localMediaProgress.save()
                statusNotification["localMediaProgress"] = try localMediaProgress.asDictionary()
            }

            notifyListeners("onItemDownloadComplete", data: statusNotification)
            completion(localLibraryItem != nil)
        } catch {
            AbsLogger.error(message: "Failed to finalize downloaded library item", error: error)
            completion(false)
        }
    }
    
    
    // MARK: - Capacitor functions
    
    @objc func downloadLibraryItem(_ call: CAPPluginCall) {
        startupReconciliation.notify(queue: .main) { [weak self] in
            self?.startDownloadLibraryItem(call)
        }
    }

    private func startDownloadLibraryItem(_ call: CAPPluginCall) {
        let libraryItemId = call.getString("libraryItemId")
        var episodeId = call.getString("episodeId")
        if ( episodeId == "null" ) { episodeId = nil }
        
        AbsLogger.info(message: "Download library item \(libraryItemId ?? "N/A") / episode \(episodeId ?? "N/A")")
        guard let libraryItemId = libraryItemId else { return call.resolve(["error": "libraryItemId not specified"]) }
        guard let activeConfig = Store.serverConfig else { return call.resolve(["error": "No active server"]) }
        let owner = DownloadOwner(activeConfig)
        
        ApiClient.getLibraryItemWithProgress(libraryItemId: libraryItemId, episodeId: episodeId) { [weak self] libraryItem in
            if let libraryItem = libraryItem {
                AbsLogger.info(message: "Got library item from server \(libraryItem.id)")
                do {
                    if let episodeId = episodeId {
                        // Download a podcast episode
                        guard libraryItem.mediaType == "podcast" else { throw LibraryItemDownloadError.libraryItemNotPodcast }
                        let episode = libraryItem.media?.episodes.enumerated().first(where: { $1.id == episodeId })?.element
                        guard let episode = episode else { throw LibraryItemDownloadError.podcastEpisodeNotFound }
                        try self?.startLibraryItemDownload(libraryItem, episode: episode, owner: owner)
                    } else {
                        // Download a book
                        try self?.startLibraryItemDownload(libraryItem, owner: owner)
                    }
                    call.resolve()
                } catch {
                    debugPrint(error)
                    call.resolve(["error": "Failed to download"])
                }
            } else {
                call.resolve(["error": "Server request failed"])
            }
        }
    }
    
    private func startLibraryItemDownload(_ item: LibraryItem, owner: DownloadOwner) throws {
        try startLibraryItemDownload(item, episode: nil, owner: owner)
    }
    
    private func startLibraryItemDownload(_ item: LibraryItem, episode: PodcastEpisode?, owner: DownloadOwner) throws {
        let tracks = List<AudioTrack>()
        var episodeId: String?
        
        // Handle the different media type downloads
        switch item.mediaType {
        case "book":
            guard item.media?.tracks.count ?? 0 > 0 || item.media?.ebookFile != nil else { throw LibraryItemDownloadError.noTracks }
            item.media?.tracks.forEach { t in tracks.append(AudioTrack.detachCopy(of: t)!) }
        case "podcast":
            guard let episode = episode else { throw LibraryItemDownloadError.podcastEpisodeNotFound }
            guard let podcastTrack = episode.audioTrack else { throw LibraryItemDownloadError.noTracks }
            episodeId = episode.id
            tracks.append(AudioTrack.detachCopy(of: podcastTrack)!)
        default:
            throw LibraryItemDownloadError.unknownMediaType
        }
        
        // Queue up everything for downloading
        let downloadItem = DownloadItem(libraryItem: item, episodeId: episodeId, server: owner.asServerConfig())
        if let existing = Database.shared.getDownloadItem(downloadItemId: downloadItem.id!) {
            if existing.isDoneDownloading() && !existing.didDownloadSuccessfully() {
                for part in existing.downloadItemParts {
                    try? resumeStore.remove(forPartId: part.id)
                }
                try existing.delete()
            } else {
                try? notifyListeners("onDownloadItem", data: existing.asDictionary(), retainUntilConsumed: true)
                let frozen = existing.freeze()
                progressStatusQueue.async(flags: .barrier) {
                    if let itemId = frozen.id { self.downloadItemProgress[itemId] = frozen }
                }
                notifyDownloadProgress()
                return
            }
        }

        var tasks = [DownloadItemPartTask]()
        for (i, track) in tracks.enumerated() {
            let task = try startLibraryItemTrackDownload(downloadItemId: downloadItem.id!, item: item, position: i, track: track, episode: episode, owner: owner)
            downloadItem.downloadItemParts.append(task.part)
            tasks.append(task)
        }
        
        if (item.media?.ebookFile != nil) {
            let task = try startLibraryItemEbookDownload(downloadItemId: downloadItem.id!, item: item, ebookFile: item.media!.ebookFile!, owner: owner)
            downloadItem.downloadItemParts.append(task.part)
            tasks.append(task)
        }
        
        // Also download the cover
        if item.media?.coverPath != nil && !(item.media?.coverPath!.isEmpty ?? true) {
            if let task = try? startLibraryItemCoverDownload(downloadItemId: downloadItem.id!, item: item, owner: owner) {
                downloadItem.downloadItemParts.append(task.part)
                tasks.append(task)
            }
        }
        
        // Notify client of download item
        try? self.notifyListeners("onDownloadItem", data: downloadItem.asDictionary())
        
        // Persist in the database before status start coming in
        try Database.shared.saveDownloadItem(downloadItem)

        // Add all tasks to the download queue
        downloadQueueLock.lock()
        let queuedTasks = tasks.map {
            QueuedDownload(partId: $0.partId, filename: $0.filename, task: $0.task)
        }
        for queuedTask in queuedTasks {
            currentTaskIdentifierByPartId[queuedTask.partId] = queuedTask.task.taskIdentifier
        }
        pendingDownloadTasks.append(contentsOf: queuedTasks)
        downloadQueueLock.unlock()

        AbsLogger.info(message: "Added \(tasks.count) tasks to download queue. Starting downloads...")

        // Start downloading (up to maxConcurrentDownloads at a time)
        startNextDownloadInQueue()
    }
    
    private func startLibraryItemTrackDownload(downloadItemId: String, item: LibraryItem, position: Int, track: AudioTrack, episode: PodcastEpisode?, owner: DownloadOwner) throws -> DownloadItemPartTask {
        AbsLogger.info(message: "TRACK \(track.contentUrl!)")

        // If we don't name metadata, then we can't proceed
        guard let filename = track.metadata?.filename else {
            throw LibraryItemDownloadError.noMetadata
        }

        let serverPath = serverPathForTrack(item: item, track: track)
        let itemDirectory = try createLibraryItemFileDirectory(item: item)
        let localUrl = "\(itemDirectory)/\(filename)"

        let part = DownloadItemPart(downloadItemId: downloadItemId, filename: filename, destination: localUrl, itemTitle: track.title ?? "Unknown", serverPath: serverPath, serverAddress: owner.address, token: owner.token, audioTrack: track, episode: episode, ebookFile: nil, size: track.metadata?.size ?? 0)
        let task = session.downloadTask(with: part.downloadURL!)

        // Store the id on the task so the download item can be pulled from the database later
        task.taskDescription = part.id

        return DownloadItemPartTask(part: part, task: task, partId: part.id, filename: filename)
    }
    
    private func startLibraryItemEbookDownload(downloadItemId: String, item: LibraryItem, ebookFile: EBookFile, owner: DownloadOwner) throws -> DownloadItemPartTask {
        let filename = ebookFile.metadata?.filename ?? "ebook.\(ebookFile.ebookFormat)"
        let serverPath = "/api/items/\(item.id)/file/\(ebookFile.ino)/download"
        let itemDirectory = try createLibraryItemFileDirectory(item: item)
        let localUrl = "\(itemDirectory)/\(filename)"

        let part = DownloadItemPart(downloadItemId: downloadItemId, filename: filename, destination: localUrl, itemTitle: filename, serverPath: serverPath, serverAddress: owner.address, token: owner.token, audioTrack: nil, episode: nil, ebookFile: ebookFile, size: ebookFile.metadata?.size ?? 0)
        let task = session.downloadTask(with: part.downloadURL!)

        // Store the id on the task so the download item can be pulled from the database later
        task.taskDescription = part.id

        return DownloadItemPartTask(part: part, task: task, partId: part.id, filename: filename)
    }
    
    private func startLibraryItemCoverDownload(downloadItemId: String, item: LibraryItem, owner: DownloadOwner) throws -> DownloadItemPartTask {
        let filename = "cover.jpg"
        let serverPath = "/api/items/\(item.id)/cover"
        let itemDirectory = try createLibraryItemFileDirectory(item: item)
        let localUrl = "\(itemDirectory)/\(filename)"

        // Find library file to get cover size
        let coverLibraryFile = item.libraryFiles.first(where: {
            $0.metadata?.path == item.media?.coverPath
        })

        let part = DownloadItemPart(downloadItemId: downloadItemId, filename: filename, destination: localUrl, itemTitle: "cover", serverPath: serverPath, serverAddress: owner.address, token: owner.token, audioTrack: nil, episode: nil, ebookFile: nil, size: coverLibraryFile?.metadata?.size ?? 0)
        let task = session.downloadTask(with: part.downloadURL!)

        // Store the id on the task so the download item can be pulled from the database later
        task.taskDescription = part.id

        return DownloadItemPartTask(part: part, task: task, partId: part.id, filename: filename)
    }
    
    private func serverPathForTrack(item: LibraryItem, track: AudioTrack) -> String {
        // TODO: Future server release should include ino with AudioFile or FileMetadata
        let trackPath = track.metadata?.path ?? ""
        
        var audioFileIno = ""
        if (item.mediaType == "podcast") {
            let podcastEpisodes = item.media?.episodes ?? List<PodcastEpisode>()
            let matchingEpisode = podcastEpisodes.first(where: { $0.audioFile?.metadata?.path == trackPath })
            audioFileIno = matchingEpisode?.audioFile?.ino ?? ""
        } else {
            let audioFiles = item.media?.audioFiles ?? List<AudioFile>()
            let matchingAudioFile = audioFiles.first(where: { $0.metadata?.path == trackPath })
            audioFileIno = matchingAudioFile?.ino ?? ""
        }

        return "/api/items/\(item.id)/file/\(audioFileIno)/download"
    }
    
    private func createLibraryItemFileDirectory(item: LibraryItem) throws -> String {
        let itemDirectory = item.id
        AbsLogger.info(message: "ITEM DIR \(itemDirectory)")
        
        guard AbsDownloader.itemDownloadFolder(path: itemDirectory) != nil else {
            AbsLogger.error(message: "Failed to CREATE LI DIRECTORY \(itemDirectory)")
            throw LibraryItemDownloadError.failedDirectory
        }
        
        return itemDirectory
    }
    
    static func itemDownloadFolder(path: String) -> URL? {
        do {
            var itemFolder = AbsDownloader.downloadsDirectory.appendingPathComponent(path)
            
            if !FileManager.default.fileExists(atPath: itemFolder.path) {
                try FileManager.default.createDirectory(at: itemFolder, withIntermediateDirectories: true)
            }
            
            // Make sure we don't backup download files to iCloud
            var resourceValues = URLResourceValues()
            resourceValues.isExcludedFromBackup = true
            try itemFolder.setResourceValues(resourceValues)
            
            return itemFolder
        } catch {
            AbsLogger.error(message: "Failed to CREATE LI DIRECTORY \(error)", error: error)
            return nil
        }
    }
    
}


// MARK: - Class structs

typealias DownloadProgressHandler = (_ downloadItem: DownloadItem, _ downloadItemPart: DownloadItemPart) throws -> Void

struct DownloadOwner {
    let id: String
    let address: String
    let userId: String
    let token: String

    init(_ config: ServerConnectionConfig) {
        id = config.id
        address = config.address
        userId = config.userId
        token = config.token
    }

    func asServerConfig() -> ServerConnectionConfig {
        let config = ServerConnectionConfig()
        config.id = id
        config.address = address
        config.userId = userId
        config.token = token
        return config
    }
}

struct QueuedDownload {
    let partId: String
    let filename: String
    let task: URLSessionDownloadTask
}

struct DownloadItemPartTask {
    let part: DownloadItemPart
    let task: URLSessionDownloadTask
    let partId: String // Cache the ID to avoid cross-thread Realm access
    let filename: String // Cache the filename to avoid cross-thread Realm access
}

enum LibraryItemDownloadError: String, Error {
    case noTracks = "No tracks on library item"
    case noMetadata = "No metadata for track, unable to download"
    case libraryItemNotPodcast = "Library item is not a podcast but episode was requested"
    case podcastEpisodeNotFound = "Invalid podcast episode not found"
    case podcastOnlySupported = "Only podcasts are supported for this function"
    case unknownMediaType = "Unknown media type"
    case failedDirectory = "Failed to create directory"
    case failedDownload = "Failed to download item"
    case noTaskDescription = "No task description"
    case downloadItemNotFound = "DownloadItem not found"
    case downloadItemPartNotFound = "DownloadItemPart not found"
    case downloadItemPartDestinationUrlNotDefined = "DownloadItemPart destination URL not defined"
    case downloadedFileSizeMismatch = "Downloaded file size does not match expected size"
    case libraryItemNotFound = "LibraryItem not found for id"
}
