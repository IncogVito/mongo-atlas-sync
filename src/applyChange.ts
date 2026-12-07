import { ChangeStreamDocument, Db, Document } from 'mongodb'
import { createLogger } from './logger'

const log = createLogger('Apply')

/**
 * Applies one change event to the remote database. Every operation is
 * idempotent (safe to replay), because events are delivered at-least-once:
 * the resume token is persisted only after the event has been applied.
 */
export async function applyChange(event: ChangeStreamDocument, remote: Db): Promise<void> {
  const coll = 'ns' in event && event.ns && 'coll' in event.ns ? event.ns.coll : undefined

  switch (event.operationType) {
    case 'insert':
    case 'replace':
      await remote.collection(coll!).replaceOne(
        { _id: event.documentKey._id },
        event.fullDocument as Document,
        { upsert: true },
      )
      return

    case 'update':
      // fullDocument = current state of the document (updateLookup).
      // null → document was deleted in the meantime; the delete event follows.
      if (event.fullDocument) {
        await remote.collection(coll!).replaceOne(
          { _id: event.documentKey._id },
          event.fullDocument as Document,
          { upsert: true },
        )
      }
      return

    case 'delete':
      await remote.collection(coll!).deleteOne({ _id: event.documentKey._id })
      return

    case 'drop':
      await remote.collection(coll!).drop().catch(ignoreNamespaceNotFound)
      return

    case 'rename': {
      const to = event.to.coll
      await remote.collection(coll!).rename(to, { dropTarget: true }).catch(ignoreNamespaceNotFound)
      return
    }

    case 'create':
      await remote.createCollection(coll!).catch(() => { /* already exists */ })
      return

    case 'createIndexes': {
      const indexes = ((event as Document).operationDescription?.indexes ?? []) as Document[]
      for (const { key, v: _v, ns: _ns, ...options } of indexes) {
        await remote.collection(coll!).createIndex(key, options)
      }
      return
    }

    case 'dropIndexes': {
      const indexes = ((event as Document).operationDescription?.indexes ?? []) as Document[]
      for (const { name } of indexes) {
        await remote.collection(coll!).dropIndex(name).catch(ignoreNamespaceNotFound)
      }
      return
    }

    case 'dropDatabase':
      // Deliberately NOT propagated: never wipe the remote copy automatically.
      log.warn('Local database was dropped — NOT dropping remote. Resolve manually.')
      return

    default:
      log.debug(`Ignoring event: ${event.operationType}`)
  }
}

function ignoreNamespaceNotFound(err: unknown): void {
  const code = (err as { code?: number }).code
  // 26 = NamespaceNotFound, 27 = IndexNotFound
  if (code === 26 || code === 27) return
  throw err
}
