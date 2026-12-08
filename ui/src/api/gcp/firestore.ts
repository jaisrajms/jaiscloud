import { api } from '../client'
import { fetchAllPages } from '../paging'

const BASE = '/api/ui/v1/gcp/firestore'

/** The implicit database every Firestore project has. Omitted from the wire so
 * the default-database URLs stay unchanged. */
export const DEFAULT_DATABASE = '(default)'

/** A database available to the selected project. `id` is `(default)` or a
 * named database such as `orders-db`; it is sent as `?database=`. */
export interface FirestoreDatabase {
  id: string
  name?: string
  type?: string
  locationId?: string
}

export interface ListDatabasesResponse {
  databases: FirestoreDatabase[]
  total: number
}

/** Selected database plus an optional cursor for a Firestore UI request. */
export interface FirestoreRequestParams {
  database?: string
  pageToken?: string
}

/** Build the query params for a Firestore UI request. `(default)` and an empty
 * database are omitted so the default URLs are unchanged. */
function requestParams(
  params?: FirestoreRequestParams,
): Record<string, string> | undefined {
  const out: Record<string, string> = {}
  if (params?.database && params.database !== DEFAULT_DATABASE) {
    out.database = params.database
  }
  if (params?.pageToken) {
    out.pageToken = params.pageToken
  }
  return Object.keys(out).length > 0 ? out : undefined
}

/** A top-level Firestore collection within the selected database. Collections
 * are implicit (created on the first document write) and have no configuration
 * of their own. */
export interface Collection {
  id: string
}

export interface ListCollectionsResponse {
  collections: Collection[]
  total: number
  nextPageToken?: string
}

/** Firestore's typed field encoding, e.g. `{ stringValue: 'Ada' }`,
 * `{ integerValue: '42' }`, `{ doubleValue: 1.5 }`, `{ mapValue: { fields } }`.
 * The console edits this object verbatim so every value type round-trips. */
export type FirestoreFields = Record<string, unknown>

/** A Firestore document. `missing` marks a document that has no fields of its
 * own but has subcollections nested underneath it (Firestore showMissing); it
 * is browsable but has no create/update time. */
export interface FirestoreDocument {
  id: string
  name: string
  collection: string
  fields: FirestoreFields
  createTime?: string
  updateTime?: string
  missing?: boolean
}

export interface ListDocumentsResponse {
  documents: FirestoreDocument[]
  total: number
  nextPageToken?: string
}

export interface CreateDocumentRequest {
  documentId?: string
  fields: FirestoreFields
}

export interface UpdateDocumentRequest {
  fields: FirestoreFields
  /** Observed updateTime; enforced as an optimistic-concurrency precondition. */
  updateTime?: string
}

/** Body for POST /query. `scope` is a parent document path (e.g. `cities/SF`)
 * for a subcollection or collection-group query; omit it for the whole
 * database. `structuredQuery` is a Firestore StructuredQuery. */
export interface RunQueryRequest {
  scope?: string
  structuredQuery: Record<string, unknown>
}

/** Result of a runQuery: the matching documents plus the read timestamp and the
 * number of documents skipped by the query's offset. */
export interface RunQueryResponse {
  documents: FirestoreDocument[]
  readTime?: string
  skippedResults?: number
}

/** A field of a composite index: directional (`order`) or array (`arrayConfig`). */
export interface FirestoreIndexField {
  fieldPath: string
  order?: 'ASCENDING' | 'DESCENDING'
  arrayConfig?: 'CONTAINS'
}

export type FirestoreQueryScope = 'COLLECTION' | 'COLLECTION_GROUP'

/** A Firestore composite index. `id`/`collectionGroup` are derived server-side
 * from the fully-qualified resource `name`. */
export interface FirestoreIndex {
  name: string
  id: string
  collectionGroup: string
  queryScope?: FirestoreQueryScope
  state?: string
  fields: FirestoreIndexField[]
}

export interface ListIndexesResponse {
  indexes: FirestoreIndex[]
  total: number
  nextPageToken?: string
}

export interface CreateIndexRequest {
  collectionGroup: string
  queryScope?: FirestoreQueryScope
  fields: FirestoreIndexField[]
}

/** Every database in the selected project, including the implicit `(default)`. */
export const listDatabases = () => api.get<ListDatabasesResponse>(`${BASE}/databases`)

/** List every top-level collection in the selected database; pass `pageToken`
 * for a single raw page. */
export async function listCollections(
  params?: FirestoreRequestParams,
): Promise<ListCollectionsResponse> {
  if (params?.pageToken) {
    return api.get<ListCollectionsResponse>(`${BASE}/collections`, requestParams(params))
  }
  const collections = await fetchAllPages(
    (pageToken) =>
      api.get<ListCollectionsResponse>(
        `${BASE}/collections`,
        requestParams({ database: params?.database, pageToken }),
      ),
    (page) => page.collections,
  )
  return { collections, total: collections.length }
}

/** Composite indexes. `collectionGroup` omitted lists the whole database (the
 * server applies the `-` wildcard). Pass `pageToken` for a single raw page. */
export async function listIndexes(
  collectionGroup?: string,
  params?: FirestoreRequestParams,
): Promise<ListIndexesResponse> {
  const path = `${BASE}/indexes`
  const request = (pageToken?: string) => ({
    ...(collectionGroup ? { collectionGroup } : {}),
    ...requestParams({ database: params?.database, pageToken }),
  })
  if (params?.pageToken) {
    return api.get<ListIndexesResponse>(path, request(params.pageToken))
  }
  const indexes = await fetchAllPages(
    (pageToken) => api.get<ListIndexesResponse>(path, request(pageToken)),
    (page) => page.indexes,
  )
  return { indexes, total: indexes.length }
}

export const createIndex = (body: CreateIndexRequest, params?: FirestoreRequestParams) =>
  api.post<FirestoreIndex>(`${BASE}/indexes`, body, requestParams(params))

export const getIndex = (
  collectionGroup: string,
  indexId: string,
  params?: FirestoreRequestParams,
) =>
  api.get<FirestoreIndex>(
    `${BASE}/indexes/${encodeURIComponent(collectionGroup)}/${encodeURIComponent(indexId)}`,
    requestParams(params),
  )

export const deleteIndex = (
  collectionGroup: string,
  indexId: string,
  params?: FirestoreRequestParams,
) =>
  api.delete<void>(
    `${BASE}/indexes/${encodeURIComponent(collectionGroup)}/${encodeURIComponent(indexId)}`,
    requestParams(params),
  )

/** Run a StructuredQuery. `scope` is a parent document path (see RunQueryRequest). */
export const runQuery = (body: RunQueryRequest, params?: FirestoreRequestParams) =>
  api.post<RunQueryResponse>(`${BASE}/query`, body, requestParams(params))

/** Subcollection IDs of a document. `collection` may itself be a nested
 * collection path (e.g. `users/alice/orders`). Pass `pageToken` for a single
 * raw page. */
export async function listSubcollections(
  collection: string,
  document: string,
  params?: FirestoreRequestParams,
): Promise<ListCollectionsResponse> {
  const path = `${BASE}/collections/${encodeURIComponent(collection)}/documents/${encodeURIComponent(document)}/collections`
  if (params?.pageToken) {
    return api.get<ListCollectionsResponse>(path, requestParams(params))
  }
  const collections = await fetchAllPages(
    (pageToken) =>
      api.get<ListCollectionsResponse>(
        path,
        requestParams({ database: params?.database, pageToken }),
      ),
    (page) => page.collections,
  )
  return { collections, total: collections.length }
}

/** `collection` is a collection path: a root id (`users`) or a nested
 * collection path (`users/alice/orders`); the '/' is escaped on the wire. Pass
 * `pageToken` for a single raw page. */
export async function listDocuments(
  collection: string,
  params?: FirestoreRequestParams,
): Promise<ListDocumentsResponse> {
  const path = `${BASE}/collections/${encodeURIComponent(collection)}/documents`
  if (params?.pageToken) {
    return api.get<ListDocumentsResponse>(path, requestParams(params))
  }
  const documents = await fetchAllPages(
    (pageToken) =>
      api.get<ListDocumentsResponse>(
        path,
        requestParams({ database: params?.database, pageToken }),
      ),
    (page) => page.documents,
  )
  return { documents, total: documents.length }
}

export const getDocument = (
  collection: string,
  document: string,
  params?: FirestoreRequestParams,
) =>
  api.get<FirestoreDocument>(
    `${BASE}/collections/${encodeURIComponent(collection)}/documents/${encodeURIComponent(document)}`,
    requestParams(params),
  )

export const createDocument = (
  collection: string,
  body: CreateDocumentRequest,
  params?: FirestoreRequestParams,
) =>
  api.post<FirestoreDocument>(
    `${BASE}/collections/${encodeURIComponent(collection)}/documents`,
    body,
    requestParams(params),
  )

export const updateDocument = (
  collection: string,
  document: string,
  body: UpdateDocumentRequest,
  params?: FirestoreRequestParams,
) =>
  api.patch<FirestoreDocument>(
    `${BASE}/collections/${encodeURIComponent(collection)}/documents/${encodeURIComponent(document)}`,
    body,
    requestParams(params),
  )

export const deleteDocument = (
  collection: string,
  document: string,
  params?: FirestoreRequestParams,
) =>
  api.delete<void>(
    `${BASE}/collections/${encodeURIComponent(collection)}/documents/${encodeURIComponent(document)}`,
    requestParams(params),
  )
