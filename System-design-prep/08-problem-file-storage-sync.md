# Problem 08: Cloud File Storage & Sync System

## Company Context
**Inspired by:** Dropbox, Google Drive, OneDrive, Box, iCloud Drive  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a cloud file storage and synchronization system that allows users to store files, sync them across multiple devices, share with others, and collaborate in real-time. The system must handle billions of files, provide instant sync, detect conflicts, and ensure data durability.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Registered Users | 700 million |
| Daily Active Users (DAU) | 100 million |
| Files Stored | 500 billion |
| Total Storage | 2 exabytes (EB) |
| Daily File Uploads | 1 billion |
| Peak Upload/Sync Operations | 50,000/second |
| Average File Size | 2 MB |
| Median File Size | 100 KB (many small files) |
| Largest Single File | 50 GB (video) |
| Files per User (average) | 700 |
| Devices per User | 2.5 average |
| Sync Latency Target | < 5 seconds for small files |

---

## Functional Requirements

1. **File Operations**
   - Upload files (web, desktop, mobile)
   - Download files
   - Delete files (move to trash, permanent delete)
   - Rename and move files
   - Create folders and organize hierarchy

2. **Sync**
   - Sync files across all user's devices
   - Sync only changed portions of files (delta sync)
   - Handle offline changes and sync on reconnect
   - Conflict detection and resolution

3. **Sharing & Collaboration**
   - Share files/folders via link
   - Share with specific users (view/edit permissions)
   - Collaborative editing (real-time for supported file types)
   - Team folders for businesses

4. **Version History**
   - Keep version history of files
   - Restore previous versions
   - Show file activity log

5. **Search**
   - Search by file name
   - Full-text search within documents (OCR for images)

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Upload Speed | Maximize (match user's bandwidth) |
| Sync Latency | < 5 seconds (small files), < 30 seconds (large) |
| Durability | 99.999999999% (11 nines) |
| Availability | 99.9% |
| Data Consistency | Eventual (sync), strong (file metadata) |
| Concurrent Edits | Conflict-free for collaborative docs |
| Deduplication | Cross-user block-level dedup |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through the end-to-end flow when a user saves a file on their laptop.
2. How do you detect that a file has changed and needs syncing?
3. What's the bottleneck in uploading a 50 GB video file? How do you optimize?
4. How do you handle millions of devices connecting simultaneously (morning boot-up)?
5. How do you ensure sync is instantaneous for small files (< 1 MB)?

### File Storage & Chunking

6. How would you chunk files for efficient storage and sync?
7. How do you implement deduplication? Block-level vs file-level?
8. How do you calculate file checksums efficiently for large files?
9. What storage backend would you use? Object storage vs block storage?
10. How do you handle storage for 2 exabytes? Cost optimization strategies?

### Sync Protocol

11. How does the sync protocol work? Push vs pull?
12. How do you sync only the changed parts of a file (delta sync)?
13. How do you handle sync when user is offline for a week, then reconnects?
14. How do you detect and resolve conflicts when two devices edit the same file?
15. How do you sync file deletions across devices?

### Metadata & Database

16. Design the database schema for files and folders.
17. How do you handle hierarchical folder structures efficiently?
18. How do you support fast listing of folder contents (even with 10K files)?
19. How do you implement search across file names and contents?
20. How do you handle metadata consistency across regions?

### Sharing & Permissions

21. How do you implement sharing a file via link?
22. How do you handle permission inheritance in nested folders?
23. How do you revoke access to shared files?
24. How do you implement team folders with thousands of members?
25. How do you handle the case where a shared file is deleted by the owner?

### Consistency & Availability Trade-offs

26. User edits file on laptop (offline), someone else edits on web. What happens on sync?
27. How do you ensure a file isn't corrupted during upload interruption?
28. How do you handle the CAP theorem for a global file sync system?
29. What happens if the sync service goes down while a user is uploading?

### Failure Scenarios & Edge Cases

30. User's hard drive corrupts. How do you detect and prevent syncing bad data?
31. User accidentally deletes entire folder. What's the recovery process?
32. Desktop client crashes during sync. How do you resume without re-uploading?
33. How do you handle a "sync loop" where two devices keep overwriting each other?
34. How do you deal with case sensitivity differences (Mac vs Windows vs Linux)?
35. User renames a file while it's being uploaded from another device. What happens?

### Dropbox-Specific Considerations

36. How does Dropbox's LAN sync work (syncing between devices on same network)?
37. How would you implement Smart Sync (files visible but not downloaded)?
38. How do you handle Dropbox Paper (collaborative documents)?
39. How do you implement Dropbox Rewind (restore entire account to point in time)?
40. How do you support third-party app integrations via API?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Storage Failure** | S3 bucket in one region becomes unavailable |
| **Metadata Corruption** | Database has inconsistent folder hierarchy |
| **Sync Storm** | 1M devices come online after maintenance window |
| **Conflict Hell** | User with poor network creates dozens of conflicted copies |
| **Large File Stall** | 50 GB upload at 90% fails, user frustrated |
| **Ransomware** | Malware encrypts all files, Dropbox happily syncs encrypted versions |

---

## Estimation Exercises

1. **Storage:** How much storage for 500B files at 2 MB average?
2. **Bandwidth:** Bandwidth for 1B uploads/day at 2 MB each?
3. **Metadata:** Database size for file metadata of 500B files?
4. **Dedup Savings:** How much storage saved with 50% deduplication?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] File upload flow (chunking, checksums, resume)
- [ ] File storage (object store, replication, durability)
- [ ] Sync protocol (change detection, delta sync)
- [ ] Metadata database (files, folders, versions)
- [ ] Conflict detection and resolution
- [ ] Sharing and permissions model
- [ ] Desktop client architecture (file watcher, local DB)
- [ ] Deduplication strategy
- [ ] Version history storage
- [ ] Notification system (device-to-device sync trigger)
- [ ] Search infrastructure
