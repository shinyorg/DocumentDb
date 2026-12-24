// One connection per database name: several IndexedDbDocumentStore instances (each with its own DatabaseName) live
// side by side in the same module, so every call names its database. An entry remembers the union of object stores
// every store on that database needs, and the version they asked for, so a dropped connection can be reopened.
const connections = new Map(); // databaseName -> { db, version, storeNames: Set<string>, queue: Promise }

function openDatabase(databaseName, version, storeNames) {
    return new Promise((resolve, reject) => {
        const request = version === undefined ? indexedDB.open(databaseName) : indexedDB.open(databaseName, version);

        request.onupgradeneeded = (event) => {
            const database = event.target.result;
            for (const storeName of storeNames) {
                if (!database.objectStoreNames.contains(storeName)) {
                    const store = database.createObjectStore(storeName, { keyPath: 'key' });
                    store.createIndex('typeName', 'typeName', { unique: false });
                }
            }
        };

        // Another connection (another tab, or an older one here) still holds the database open at the old version.
        // Those connections close themselves on 'versionchange', after which this open proceeds.
        request.onblocked = () => console.warn(`Shiny IndexedDB: opening '${databaseName}' is waiting for other connections to close.`);
        request.onsuccess = (event) => resolve(event.target.result);
        request.onerror = (event) => reject(new Error(`Failed to open IndexedDB '${databaseName}': ${event.target.error}`));
    });
}

// Opens the database at its current version, then — when the requested version is newer or an object store some
// mapping needs is missing (a store added after the database was first created) — reopens it one version up so
// onupgradeneeded can create the missing stores. Object stores can only be created during a version change.
async function connect(databaseName, entry) {
    let db = await openDatabase(databaseName, undefined, entry.storeNames);
    const missing = [...entry.storeNames].some(n => !db.objectStoreNames.contains(n));
    if (db.version < entry.version || missing) {
        const next = Math.max(entry.version, db.version + 1);
        db.close();
        db = await openDatabase(databaseName, next, entry.storeNames);
    }
    // Close when another connection upgrades the database so its upgrade is not blocked; the next call reopens.
    db.onversionchange = () => {
        db.close();
        if (entry.db === db) entry.db = null;
    };
    db.onclose = () => {
        if (entry.db === db) entry.db = null;
    };
    entry.db = db;
    return db;
}

// Serializes connection work per database so concurrent initialize / reconnect calls don't race each other.
function enqueue(entry, work) {
    const run = entry.queue.then(work, work);
    entry.queue = run.catch(() => {});
    return run;
}

export async function initialize(databaseName, version, storeNames) {
    let entry = connections.get(databaseName);
    if (!entry) {
        entry = { db: null, version: 1, storeNames: new Set(), queue: Promise.resolve() };
        connections.set(databaseName, entry);
    }
    await enqueue(entry, async () => {
        for (const n of storeNames) entry.storeNames.add(n);
        entry.version = Math.max(entry.version, version);
        const db = entry.db;
        const satisfied = db && db.version >= entry.version && [...entry.storeNames].every(n => db.objectStoreNames.contains(n));
        if (!satisfied) {
            if (db) {
                entry.db = null;
                db.close();
            }
            await connect(databaseName, entry);
        }
    });
}

async function database(databaseName) {
    const entry = connections.get(databaseName);
    if (!entry) throw new Error(`IndexedDB '${databaseName}' has not been initialized.`);
    if (entry.db) return entry.db;
    return enqueue(entry, () => entry.db ?? connect(databaseName, entry));
}

export async function get(databaseName, storeName, key) {
    const db = await database(databaseName);
    return new Promise((resolve, reject) => {
        const tx = db.transaction(storeName, 'readonly');
        const store = tx.objectStore(storeName);
        const request = store.get(key);

        request.onsuccess = () => {
            resolve(request.result ? JSON.stringify(request.result) : null);
        };
        request.onerror = () => reject(new Error(`Get failed: ${request.error}`));
    });
}

// Called from [JSImport] — record arrives as a JSON string and is parsed here
// because [JSImport] cannot marshal arbitrary objects.
export async function put(databaseName, storeName, recordJson) {
    const db = await database(databaseName);
    const record = JSON.parse(recordJson);
    return new Promise((resolve, reject) => {
        // Resolve on tx.oncomplete (commit), not request.onsuccess — IndexedDB reports commit-time failures
        // (QuotaExceededError, constraint/abort) after the request succeeds, so resolving on the request would
        // be a false-positive success with the write silently rolled back.
        const tx = db.transaction(storeName, 'readwrite');
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(new Error(`Put failed: ${tx.error}`));
        tx.onabort = () => reject(new Error(`Put aborted: ${tx.error}`));
        tx.objectStore(storeName).put(record);
    });
}

// Atomic insert: get-check-put inside a single readwrite transaction so a concurrent overlapping insert on the
// same key can't both pass the existence check and both write. Returns 'inserted' or 'exists'.
export async function insertIfAbsent(databaseName, storeName, recordJson) {
    const db = await database(databaseName);
    const record = JSON.parse(recordJson);
    return new Promise((resolve, reject) => {
        const tx = db.transaction(storeName, 'readwrite');
        const store = tx.objectStore(storeName);
        let outcome = 'inserted';
        const getReq = store.get(record.key);
        getReq.onsuccess = () => {
            if (getReq.result) {
                outcome = 'exists';
                return; // no put — the transaction commits without a write
            }
            store.put(record);
        };
        // Resolve on commit so a commit-time failure (quota/abort) surfaces as a rejection, not a false success.
        tx.oncomplete = () => resolve(outcome);
        tx.onerror = () => reject(new Error(`Insert failed: ${tx.error}`));
        tx.onabort = () => reject(new Error(`Insert aborted: ${tx.error}`));
    });
}

// Atomic update with optional optimistic-concurrency check: get-check-put in one readwrite transaction so the
// version CAS (and the existence check) can't be defeated by an interleaved write. When checkVersion is true the
// stored version is read from the existing body at versionPath (a single top-level property, matching the C#
// path) and compared to expectedVersion. Preserves the existing createdAt. Returns 'updated', 'missing', or
// 'conflict:<storedVersion>'.
export async function updateIfVersionMatches(databaseName, storeName, recordJson, checkVersion, expectedVersion, versionPath) {
    const db = await database(databaseName);
    const record = JSON.parse(recordJson);
    return new Promise((resolve, reject) => {
        const tx = db.transaction(storeName, 'readwrite');
        const store = tx.objectStore(storeName);
        let outcome = 'updated';
        const getReq = store.get(record.key);
        getReq.onsuccess = () => {
            const existing = getReq.result;
            if (!existing) {
                outcome = 'missing';
                return;
            }
            if (checkVersion) {
                let stored = 0;
                try {
                    const data = JSON.parse(existing.data);
                    const v = data[versionPath];
                    stored = typeof v === 'number' ? v : 0;
                } catch { stored = 0; }
                if (stored !== expectedVersion) {
                    outcome = 'conflict:' + stored;
                    return;
                }
            }
            record.createdAt = existing.createdAt; // preserve the original creation time
            store.put(record);
        };
        tx.oncomplete = () => resolve(outcome);
        tx.onerror = () => reject(new Error(`Update failed: ${tx.error}`));
        tx.onabort = () => reject(new Error(`Update aborted: ${tx.error}`));
    });
}

export async function remove(databaseName, storeName, key) {
    const db = await database(databaseName);
    return new Promise((resolve, reject) => {
        const tx = db.transaction(storeName, 'readwrite');
        const store = tx.objectStore(storeName);
        let existed = false;
        const getReq = store.get(key);
        getReq.onsuccess = () => {
            if (getReq.result) {
                existed = true;
                store.delete(key);
            }
        };
        // Report the outcome only once the transaction commits (so an abort surfaces as a failure).
        tx.oncomplete = () => resolve(existed);
        tx.onerror = () => reject(new Error(`Delete failed: ${tx.error}`));
        tx.onabort = () => reject(new Error(`Delete aborted: ${tx.error}`));
    });
}

// Returns a JSON string of the records array — [JSImport] cannot marshal
// arbitrary object arrays back to C# without serialization.
export async function getAllByTypeName(databaseName, storeName, typeName) {
    const db = await database(databaseName);
    return new Promise((resolve, reject) => {
        const tx = db.transaction(storeName, 'readonly');
        const store = tx.objectStore(storeName);
        const index = store.index('typeName');
        const request = index.getAll(typeName);

        request.onsuccess = () => resolve(JSON.stringify(request.result || []));
        request.onerror = () => reject(new Error(`GetAll failed: ${request.error}`));
    });
}

export async function countByTypeName(databaseName, storeName, typeName) {
    const db = await database(databaseName);
    return new Promise((resolve, reject) => {
        const tx = db.transaction(storeName, 'readonly');
        const store = tx.objectStore(storeName);
        const index = store.index('typeName');
        const request = index.count(typeName);

        request.onsuccess = () => resolve(request.result);
        request.onerror = () => reject(new Error(`Count failed: ${request.error}`));
    });
}

export async function clearByTypeName(databaseName, storeName, typeName) {
    const db = await database(databaseName);
    return new Promise((resolve, reject) => {
        const tx = db.transaction(storeName, 'readwrite');
        const store = tx.objectStore(storeName);
        const index = store.index('typeName');
        let deleted = 0;
        const request = index.getAllKeys(typeName);
        request.onsuccess = () => {
            for (const key of request.result) {
                store.delete(key);
                deleted++;
            }
        };
        // Resolve the count only once the whole batch commits.
        tx.oncomplete = () => resolve(deleted);
        tx.onerror = () => reject(new Error(`Clear failed: ${tx.error}`));
        tx.onabort = () => reject(new Error(`Clear aborted: ${tx.error}`));
    });
}

// Called from [JSImport] — records arrive as a JSON string and are parsed here.
export async function batchPut(databaseName, storeName, recordsJson) {
    const db = await database(databaseName);
    const records = JSON.parse(recordsJson);
    return new Promise((resolve, reject) => {
        const tx = db.transaction(storeName, 'readwrite');
        const store = tx.objectStore(storeName);

        for (const record of records) {
            store.put(record);
        }

        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(new Error(`Batch put failed: ${tx.error}`));
        tx.onabort = () => reject(new Error(`Batch put aborted: ${tx.error}`));
    });
}

export async function batchDelete(databaseName, storeName, keys) {
    const db = await database(databaseName);
    return new Promise((resolve, reject) => {
        const tx = db.transaction(storeName, 'readwrite');
        const store = tx.objectStore(storeName);

        for (const key of keys) {
            store.delete(key);
        }

        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(new Error(`Batch delete failed: ${tx.error}`));
        tx.onabort = () => reject(new Error(`Batch delete aborted: ${tx.error}`));
    });
}

// Unique-index-aware write (MapUniqueIndex). Every op's document change and its unique-index reservations commit in
// ONE readwrite transaction, and nothing is written unless every op passes:
//   op.expectedData — the stored body must still equal it (null: the document must not exist), else the op is stale;
//   op.claims       — reservation records the document must hold afterwards; one held by another document is a violation;
//   op.releases     — reservation keys the document gives up (deleted only while it still owns them);
//   op.record       — the document to put, or null to delete op.key.
// A reservation record is { key, id: owning document key, typeName: '~unique:<type>', data: index name }, so the
// typeName index never returns it for a real type. Ops apply in order against an in-memory view, so two ops in one
// batch claiming the same value collide. Returns 'ok', 'stale:<op>' or 'unique:<op>:<indexName>'.
export async function writeDocuments(databaseName, storeName, opsJson) {
    const db = await database(databaseName);
    const ops = JSON.parse(opsJson);
    return new Promise((resolve, reject) => {
        const tx = db.transaction(storeName, 'readwrite');
        const store = tx.objectStore(storeName);
        const view = new Map();
        const dirty = new Set();
        let outcome = 'ok';

        const apply = () => {
            for (let i = 0; i < ops.length; i++) {
                const op = ops[i];
                const stored = view.get(op.key);
                if ((stored ? stored.data : null) !== op.expectedData) {
                    outcome = 'stale:' + i;
                    return;
                }
                for (const key of op.releases) {
                    const held = view.get(key);
                    if (held && held.id === op.key) {
                        view.set(key, null);
                        dirty.add(key);
                    }
                }
                for (const claim of op.claims) {
                    const held = view.get(claim.key);
                    if (held && held.id !== op.key) {
                        outcome = 'unique:' + i + ':' + claim.index;
                        return;
                    }
                    view.set(claim.key, { key: claim.key, id: op.key, typeName: claim.typeName, data: claim.index, createdAt: '', updatedAt: '' });
                    dirty.add(claim.key);
                }
                view.set(op.key, op.record);
                dirty.add(op.key);
            }
            // Every op passed — write the final state of each touched key.
            for (const key of dirty) {
                const value = view.get(key);
                if (value) {
                    store.put(value);
                } else {
                    store.delete(key);
                }
            }
        };

        const keys = new Set();
        for (const op of ops) {
            keys.add(op.key);
            for (const claim of op.claims) keys.add(claim.key);
            for (const key of op.releases) keys.add(key);
        }
        let pending = keys.size;
        for (const key of keys) {
            const request = store.get(key);
            request.onsuccess = () => {
                view.set(key, request.result ?? null);
                pending--;
                if (pending === 0) apply();
            };
        }
        if (pending === 0) apply();

        // Resolve on commit so a commit-time failure (quota/abort) surfaces as a rejection, not a false success.
        tx.oncomplete = () => resolve(outcome);
        tx.onerror = () => reject(new Error(`Write failed: ${tx.error}`));
        tx.onabort = () => reject(new Error(`Write aborted: ${tx.error}`));
    });
}

// Clears every record under several type names in one transaction — a type's documents and its unique-index
// reservations go together. Returns the number removed under the first type name.
export async function clearByTypeNames(databaseName, storeName, typeNames) {
    const db = await database(databaseName);
    return new Promise((resolve, reject) => {
        const tx = db.transaction(storeName, 'readwrite');
        const store = tx.objectStore(storeName);
        const index = store.index('typeName');
        let deleted = 0;
        typeNames.forEach((typeName, i) => {
            const request = index.getAllKeys(typeName);
            request.onsuccess = () => {
                for (const key of request.result) {
                    store.delete(key);
                    if (i === 0) deleted++;
                }
            };
        });
        tx.oncomplete = () => resolve(deleted);
        tx.onerror = () => reject(new Error(`Clear failed: ${tx.error}`));
        tx.onabort = () => reject(new Error(`Clear aborted: ${tx.error}`));
    });
}
