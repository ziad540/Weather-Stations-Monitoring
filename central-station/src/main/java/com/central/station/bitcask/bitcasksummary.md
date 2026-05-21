Here is your official **Bitcask Reference Manual**. Keep this by your side; it is the architectural blueprint for everything we are about to build.

## Bitcask Reference Manual

### 1. Core Glossary

| Component | Definition |
| --- | --- |
| **Keydir** | The central in-memory hash map. Maps every active key to its exact file ID, byte offset, and size. |
| **Active File** | The single, currently open file on disk where all new writes and deletes are strictly appended. |
| **Immutable Files** | Older, read-only data files. Created when an Active File reaches its size limit and rolls over. |
| **Tombstone** | A special marker record appended to the log to indicate a key has been deleted. |
| **Compaction** | A background garbage collection process. Iterates over immutable files to discard obsolete data and reclaim disk space. |
| **Hint File** | A tiny, stripped-down file created during compaction containing only keys and their coordinates (no values). |
| **CRC** | Cyclic Redundancy Check. A mathematical fingerprint stored with each record to detect physical data corruption. |

---

### 2. The Golden Rules (Architectural Invariants)

If you break these rules, the database will fail.

1. **Strictly Append-Only:** You must *never* overwrite, modify, or erase existing bytes in a data file.
2. **Single Writer, Multiple Readers:** Only one thread may append to the Active File. Thousands of threads may read from Immutable Files simultaneously.
3. **Disk Before RAM:** During a write, you must successfully flush the record to the physical disk *before* updating the Keydir in RAM.
4. **RAM Boundary:** The system is constrained by memory. Every single key in the database must fit in the server's RAM simultaneously.
5. **Absolute Positional Reads:** Concurrent readers must use stateless reads (`read(buffer, offset)`) bypassing the OS file cursor to prevent race conditions.

---

### 3. Data Layouts

To read and write successfully, our Java `ByteBuffer` logic must adhere strictly to these byte offsets.

#### Standard Data Record

Appended to the Active File for every `put` and `delete`.

| Field | Size in Bytes | Data Type | Purpose |
| --- | --- | --- | --- |
| **CRC** | 4 | Integer | Corruption detection payload fingerprint |
| **Timestamp** | 8 | Long | Milliseconds epoch for conflict resolution |
| **Key Size** | 4 | Integer | Number of bytes to read for the Key |
| **Value Size** | 4 | Integer | Number of bytes to read for the Value |
| **Key** | Variable | Byte Array | The actual string key |
| **Value** | Variable | Byte Array | The actual data (or a Tombstone marker) |

#### Hint File Record

Written alongside compacted files for lightning-fast recovery.

| Field | Size in Bytes | Data Type | Purpose |
| --- | --- | --- | --- |
| **Timestamp** | 8 | Long | Milliseconds epoch |
| **Key Size** | 4 | Integer | Number of bytes to read for the Key |
| **Value Size** | 4 | Integer | Size of the value sitting in the *data* file |
| **Value Offset** | 8 | Long | The exact byte position in the *data* file |
| **Key** | Variable | Byte Array | The actual string key |

---

### 4. Operation Flows

#### 1. Put (Write) Lifecycle

1. Serialize the new record (Calculate sizes, Timestamp, CRC, Key, Value).
2. Lock the writer thread.
3. Get the current byte position of the Active File.
4. Append the serialized byte array to the Active File.
5. Update the in-memory Keydir with the file ID, new offset, and value size.
6. Unlock the writer thread.

#### 2. Get (Read) Lifecycle

1. Lookup the key in the in-memory Keydir. Return `null` if not found.
2. Extract the target File ID, byte offset, and value size.
3. Open (or fetch from cache) the specific Immutable File (or Active File).
4. Perform an absolute positional read (`pread`) to fetch exactly `value_size` bytes.
5. Validate the CRC against the read payload. Return the Value.

#### 3. Delete Lifecycle

1. Serialize a Tombstone record (Standard record, but the Value is a unique deletion marker).
2. Append the Tombstone to the Active File (just like a normal Put).
3. Remove the key entirely from the in-memory Keydir.

#### 4. Compaction Lifecycle (Background)

1. Iterate sequentially through older Immutable Files.
2. Read each record. Check the Keydir: *Does this record's offset match the Keydir's offset?*
3. If NO: The record is obsolete or deleted. Ignore it.
4. If YES: The record is valid. Append it to a new Compacted Data File.
5. Simultaneously, append its coordinates to a new Hint File.
6. Once finished, update the Keydir to point to the new Compacted File, and safely delete the old Immutable Files.

#### 5. Crash Recovery (Startup) Lifecycle

1. Acquire the OS-level directory lock to ensure single-process ownership.
2. Iterate through all Hint Files. Load coordinates directly into the Keydir.
3. Open the Active Data File.
4. Read sequentially from start to finish, updating the Keydir for each valid record.
5. Stop reading if an EOF or invalid CRC is detected (handling mid-write crashes cleanly).
6. Begin accepting user requests.

---