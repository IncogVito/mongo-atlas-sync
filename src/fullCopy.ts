import { AnyBulkWriteOperation, BSON, Db, Document } from 'mongodb'
import { config } from './config'
import { createLogger } from './logger'

const { EJSON } = BSON
const log = createLogger('FullCopy')

/**
 * authorizedCollections: users with per-collection privileges (common on Atlas)
 * are not allowed a database-wide listCollections — this lists the collections
 * they may access instead.
 */
async function collectionNames(db: Db): Promise<string[]> {
  const cols = await db
    .listCollections({ type: 'collection' }, { nameOnly: true, authorizedCollections: true })
    .toArray()
  return cols
    .map(c => c.name)
    .filter(n => n !== config.stateCollection && !n.startsWith('system.'))
    .sort()
}

/** True when the database has no user collections (only, at most, the sync state). */
export async function isEmpty(db: Db): Promise<boolean> {
  return (await collectionNames(db)).length === 0
}

/** Copies secondary indexes of one collection from `from` to `to` (the _id index always exists). */
async function copyIndexes(name: string, from: Db, to: Db): Promise<void> {
  const indexes = await from.collection(name).indexes()
  for (const idx of indexes) {
    if (idx.name === '_id_') continue
    const { key, v: _v, ns: _ns, ...options } = idx as Document
    try {
      await to.collection(name).createIndex(key, options)
    } catch (err) {
      log.warn(`  index ${name}.${idx.name} not copied: ${(err as Error).message}`)
    }
  }
}

/**
 * Bootstrap: remote → local. Only used when the local database is empty
 * (first start). Never overwrites local data.
 */
export async function bootstrapFromRemote(local: Db, remote: Db): Promise<void> {
  const names = await collectionNames(remote)
  log.info(`Bootstrap remote → local: ${names.length} collections`)

  for (const name of names) {
    await local.createCollection(name).catch(() => { /* already exists */ })
    await copyIndexes(name, remote, local)

    let batch: Document[] = []
    let copied = 0
    for await (const doc of remote.collection(name).find()) {
      batch.push(doc)
      if (batch.length >= config.batchSize) {
        await local.collection(name).insertMany(batch, { ordered: false })
        copied += batch.length
        batch = []
      }
    }
    if (batch.length) {
      await local.collection(name).insertMany(batch, { ordered: false })
      copied += batch.length
    }
    log.info(`  ${name}: ${copied} documents`)
  }
}

/**
 * Reconcile: local → remote, local wins. Makes the remote database an exact
 * copy of the local one (upserts every local document, deletes remote documents
 * missing locally). Used when there is no usable resume token.
 */
export async function pushLocalToRemote(local: Db, remote: Db): Promise<void> {
  const names = await collectionNames(local)
  log.info(`Reconcile local → remote (local wins): ${names.length} collections`)

  for (const name of names) {
    await remote.createCollection(name).catch(() => { /* already exists */ })
    await copyIndexes(name, local, remote)

    const localIds = new Set<string>()
    let ops: AnyBulkWriteOperation<Document>[] = []
    let upserted = 0

    for await (const doc of local.collection(name).find()) {
      localIds.add(EJSON.stringify(doc._id))
      ops.push({ replaceOne: { filter: { _id: doc._id }, replacement: doc, upsert: true } })
      if (ops.length >= config.batchSize) {
        await remote.collection(name).bulkWrite(ops, { ordered: false })
        upserted += ops.length
        ops = []
      }
    }
    if (ops.length) {
      await remote.collection(name).bulkWrite(ops, { ordered: false })
      upserted += ops.length
    }

    let stale: unknown[] = []
    let deleted = 0
    for await (const { _id } of remote.collection(name).find({}, { projection: { _id: 1 } })) {
      if (!localIds.has(EJSON.stringify(_id))) stale.push(_id)
      if (stale.length >= config.batchSize) {
        deleted += (await remote.collection(name).deleteMany({ _id: { $in: stale } } as Document)).deletedCount
        stale = []
      }
    }
    if (stale.length) deleted += (await remote.collection(name).deleteMany({ _id: { $in: stale } } as Document)).deletedCount

    log.info(`  ${name}: upserted=${upserted} deleted_on_remote=${deleted}`)
  }

  const remoteOnly = (await collectionNames(remote)).filter(n => !names.includes(n))
  if (remoteOnly.length) {
    log.warn(`Collections only on remote (left untouched): ${remoteOnly.join(', ')}`)
  }
}
