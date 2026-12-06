import { lexToJson } from '@atproto/api'

type Obj = Record<string, unknown>

const isObject = (value: unknown): value is Obj => value !== null && typeof value === 'object'

const isPlainObject = (value: unknown): value is Obj => {
	if (!isObject(value) || Array.isArray(value)) return false
	const proto = Object.getPrototypeOf(value)
	return proto === Object.prototype || proto === null
}

/**
 * Whether a value is a blob: plain JSON (`$type: 'blob'`), a `BlobRef` from
 * any copy of @atproto/lexicon, or a blob already written in the broken
 * `{ ref, mimeType, size, original }` shape (see plainBlob).
 */
function isBlob(value: unknown): value is Obj {
	if (!isObject(value) || Array.isArray(value)) return false
	if (value.$type === 'blob') return true
	return 'ref' in value && typeof value.mimeType === 'string' && isObject(value.original)
}

/**
 * A blob as plain JSON: `{ $type: 'blob', ref: { $link }, mimeType, size }`.
 *
 * @atproto/api's lexToJson only recognises a `BlobRef` from its own copy of
 * @atproto/lexicon. AtpAgent decodes responses with @atproto/xrpc's copy, a
 * different version, so lexToJson walks those as plain objects: it keeps their
 * `original` property and drops `$type`. Each read and rewrite of a record
 * added another level. This unwraps any such nesting to the innermost blob.
 */
function plainBlob(blob: Obj): Obj {
	let inner = blob
	while (isBlob(inner.original)) inner = inner.original
	const out: Obj = {
		$type: 'blob',
		ref: (lexToJson({ ref: inner.ref } as never) as { ref: unknown }).ref,
		mimeType: inner.mimeType,
	}
	if (inner.size !== undefined) out.size = inner.size
	return out
}

function normalizeBlobs(value: unknown): unknown {
	if (Array.isArray(value)) return value.map(normalizeBlobs)
	if (isBlob(value)) return plainBlob(value)
	if (!isPlainObject(value)) return value
	const out: Obj = {}
	for (const [key, v] of Object.entries(value)) out[key] = normalizeBlobs(v)
	return out
}

/**
 * A record as plain atproto JSON: blobs as `{ $type: 'blob', ref: { $link } }`
 * and links as `{ $link }`. AtpAgent responses decode these into `BlobRef` and
 * `CID` objects, which never deep-equal the plain JSON read straight from a
 * PDS and have no `ref.$link`, so everything the sync compares or inspects
 * goes through this first. Blobs come out as a single plain blob even when the
 * input nests them (see plainBlob).
 */
export function toPlainJson<T>(value: T): T {
	if (value === undefined || value === null) return value
	return lexToJson(normalizeBlobs(value) as Parameters<typeof lexToJson>[0]) as T
}

/** The CID of a blob, whether it is plain JSON or a decoded `BlobRef`. */
export function blobCid(blob: unknown): string | undefined {
	if (blob === null || typeof blob !== 'object') return undefined
	const ref = (toPlainJson(blob) as { ref?: { $link?: unknown } }).ref
	return typeof ref?.$link === 'string' ? ref.$link : undefined
}
