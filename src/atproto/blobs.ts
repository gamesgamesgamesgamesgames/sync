import { createHash } from 'node:crypto'
import { SAFE_READ_TIMEOUT_MS } from './pds-resolver.js'

declare const blobCidBrand: unique symbol

/** A CIDv1 for raw bytes (raw codec, sha2-256), base32, as a PDS names a blob. */
export type BlobCid = string & { readonly [blobCidBrand]: true }

export interface UploadedBlob { ref: { $link: string }; mimeType: string; size: number }

/** A repo and the PDS that serves its blobs. */
export interface BlobRepo { service: string; did: string }

export type BlobPresence =
	| { kind: 'stored'; mimeType: string }
	| { kind: 'missing' }

export class BlobCheckError extends Error {
	constructor(readonly cid: BlobCid, readonly status: number) {
		super(`getBlob for ${cid} returned ${status}`)
		this.name = 'BlobCheckError'
	}
}

const CID_PREFIX = Uint8Array.from([0x01, 0x55, 0x12, 0x20])
const BASE32 = 'abcdefghijklmnopqrstuvwxyz234567'

export function blobCid(data: Uint8Array): BlobCid {
	const digest = createHash('sha256').update(data).digest()
	return `b${base32(Buffer.concat([CID_PREFIX, digest]))}` as BlobCid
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

/** The reference PDS answers 200 only for blobs a record already references. */
export async function findBlob(repo: BlobRepo, cid: BlobCid, fetchImpl: typeof fetch = fetch): Promise<BlobPresence> {
	const url = new URL('/xrpc/com.atproto.sync.getBlob', repo.service)
	url.searchParams.set('did', repo.did)
	url.searchParams.set('cid', cid)
	const response = await fetchImpl(url, { redirect: 'error', signal: AbortSignal.timeout(SAFE_READ_TIMEOUT_MS) })
	await response.body?.cancel().catch(() => undefined)
	if (response.status === 400 || response.status === 404) return { kind: 'missing' }
	if (response.status !== 200) throw new BlobCheckError(cid, response.status)
	const mimeType = response.headers.get('content-type')?.split(';')[0]?.trim() || 'application/octet-stream'
	return { kind: 'stored', mimeType }
}

/**
 * A re-upload of a blob the reference PDS already holds leaves an orphaned
 * tmp/ copy in its blobstore, so only upload what the repo lacks.
 */
export async function uploadUnlessStored(
	data: Uint8Array,
	find: (cid: BlobCid) => Promise<BlobPresence>,
	upload: () => Promise<UploadedBlob>,
): Promise<UploadedBlob> {
	const cid = blobCid(data)
	let presence: BlobPresence
	try {
		presence = await find(cid)
	} catch (err) {
		console.warn(`[blobs] Could not check blob ${cid}, uploading it:`, (err as Error).message)
		return upload()
	}
	if (presence.kind === 'missing') return upload()
	return { ref: { $link: cid }, mimeType: presence.mimeType, size: data.byteLength }
}
