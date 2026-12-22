import { createHash } from 'node:crypto'
import { SAFE_READ_TIMEOUT_MS } from './pds-resolver.js'
import { fetchWithRetry, type RetryOptions } from '../contributions/retry.js'

declare const blobCidBrand: unique symbol

/** A CIDv1 for raw bytes (raw codec, sha2-256), base32, as a PDS names a blob. */
export type BlobCid = string & { readonly [blobCidBrand]: true }

export interface UploadedBlob { ref: { $link: BlobCid }; mimeType: string; size: number }

/** A repo and the PDS that serves its blobs. */
export interface BlobRepo { service: string; did: string }

export type BlobPresence =
	| { kind: 'stored'; mimeType: string; size: number | undefined }
	| { kind: 'missing' }

export interface FindBlobOptions {
	fetch?: typeof fetch
	retry?: RetryOptions
}

export class BlobCheckError extends Error {
	constructor(readonly cid: string, readonly status: number) {
		super(`getBlob for ${cid} returned ${status}`)
		this.name = 'BlobCheckError'
	}
}

/** Still rate limited after waiting. Never a reason to upload instead. */
export class BlobCheckRateLimitedError extends BlobCheckError {
	constructor(cid: string) {
		super(cid, 429)
		this.name = 'BlobCheckRateLimitedError'
	}
}

const CID_PREFIX = Uint8Array.from([0x01, 0x55, 0x12, 0x20])
const BASE32 = 'abcdefghijklmnopqrstuvwxyz234567'
const BLOB_CID = /^bafkrei[a-z2-7]{52}$/
const HEAD_UNSUPPORTED = new Set([404, 405, 501])
const FAILURE_LOG_EVERY = 100

export function computeBlobCid(data: Uint8Array): BlobCid {
	const digest = createHash('sha256').update(data).digest()
	return `b${base32(Buffer.concat([CID_PREFIX, digest]))}` as BlobCid
}

export function parseBlobCid(value: string): BlobCid {
	if (!BLOB_CID.test(value)) throw new Error(`not a blob CID: ${value}`)
	return value as BlobCid
}

function base32(bytes: Uint8Array): string {
	let out = ''
	let value = 0
	let bits = 0
	for (const byte of bytes) {
		value = (value << 8) | byte
		bits += 8
		while (bits >= 5) {
			out += BASE32[(value >>> (bits - 5)) & 31]
			bits -= 5
		}
	}
	if (bits > 0) out += BASE32[(value << (5 - bits)) & 31]
	return out
}

/**
 * The reference PDS answers 200 only for blobs a record already references.
 * HEAD comes first: it is answered from metadata, where a GET may redirect to
 * the blobstore.
 */
export async function findBlob(repo: BlobRepo, cid: string, options: FindBlobOptions = {}): Promise<BlobPresence> {
	const fetchImpl = options.fetch ?? fetch
	const url = new URL('/xrpc/com.atproto.sync.getBlob', repo.service)
	url.searchParams.set('did', repo.did)
	url.searchParams.set('cid', cid)
	const request = async (method: 'HEAD' | 'GET') => {
		const response = await fetchWithRetry('getBlob', () => fetchImpl(url, {
			method,
			redirect: 'manual',
			signal: AbortSignal.timeout(SAFE_READ_TIMEOUT_MS),
		}), options.retry)
		await response.body?.cancel().catch(() => undefined)
		return response
	}

	let response = await request('HEAD')
	if (HEAD_UNSUPPORTED.has(response.status)) response = await request('GET')
	if (response.status === 429) throw new BlobCheckRateLimitedError(cid)
	if (response.status === 400 || response.status === 404) return { kind: 'missing' }
	if (response.status !== 200) throw new BlobCheckError(cid, response.status)

	const length = Number(response.headers.get('content-length') ?? Number.NaN)
	return {
		kind: 'stored',
		mimeType: response.headers.get('content-type')?.split(';')[0]?.trim() || 'application/octet-stream',
		size: Number.isSafeInteger(length) ? length : undefined,
	}
}

let checkFailures = 0

function noteCheckFailure(cid: BlobCid, reason: string): void {
	checkFailures++
	if (checkFailures === 1 || checkFailures % FAILURE_LOG_EVERY === 0) {
		console.warn(`[blobs] Could not confirm blob ${cid}, uploading it (${checkFailures} so far this run): ${reason}`)
	}
}

/**
 * A re-upload of a blob the reference PDS already holds leaves an orphaned
 * tmp/ copy in its blobstore, so only upload what the repo lacks. Anything
 * short of a confirmed match uploads, except a rate limit, which throws.
 */
export async function uploadUnlessStored(
	data: Uint8Array,
	find: (cid: BlobCid) => Promise<BlobPresence>,
	upload: () => Promise<UploadedBlob>,
): Promise<UploadedBlob> {
	const cid = computeBlobCid(data)
	let presence: BlobPresence
	try {
		presence = await find(cid)
	} catch (err) {
		if (err instanceof BlobCheckRateLimitedError) throw err
		noteCheckFailure(cid, (err as Error).message)
		return upload()
	}
	if (presence.kind === 'missing') return upload()
	if (presence.size !== data.byteLength) {
		noteCheckFailure(cid, `content-length ${presence.size ?? 'missing'}, expected ${data.byteLength}`)
		return upload()
	}
	return { ref: { $link: cid }, mimeType: presence.mimeType, size: data.byteLength }
}
