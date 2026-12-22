import { afterAll, afterEach, beforeAll, describe, expect, test, vi } from 'vitest'
import http from 'node:http'
import type { AddressInfo } from 'node:net'
import { AtprotoClient } from './client.js'
import { BlobCheckRateLimitedError, computeBlobCid } from './blobs.js'

const DID = 'did:web:catalogue.test'
const committed = new Map<string, { mimeType: string; size: number }>()
const uploads: string[] = []
let getBlobStatus: number[] = []
let pds: http.Server
let pdsUrl = ''

const send = (res: http.ServerResponse, status: number, body: unknown) => {
	res.writeHead(status, { 'content-type': 'application/json' })
	res.end(JSON.stringify(body))
}

beforeAll(async () => {
	pds = http.createServer(async (req, res) => {
		const url = new URL(req.url!, 'http://localhost')
		const chunks: Buffer[] = []
		for await (const chunk of req) chunks.push(chunk as Buffer)
		const body = Buffer.concat(chunks)
		switch (url.pathname) {
			case '/xrpc/com.atproto.server.createSession':
				return send(res, 200, { did: DID, handle: 'catalogue.test', accessJwt: 'a', refreshJwt: 'r', active: true })
			case '/xrpc/com.atproto.sync.getBlob': {
				const status = getBlobStatus.shift()
				if (status === 429) {
					res.writeHead(429, { 'retry-after': '0' })
					return res.end()
				}
				if (status) return send(res, status, { error: 'InternalServerError' })
				const blob = url.searchParams.get('did') === DID ? committed.get(url.searchParams.get('cid')!) : undefined
				if (!blob) return send(res, 400, { error: 'BlobNotFound', message: 'Blob not found' })
				res.writeHead(200, { 'content-type': blob.mimeType, 'content-length': blob.size })
				return res.end(req.method === 'HEAD' ? undefined : Buffer.alloc(blob.size))
			}
			case '/xrpc/com.atproto.repo.uploadBlob': {
				const cid = computeBlobCid(body)
				uploads.push(cid)
				return send(res, 200, { blob: { $type: 'blob', ref: { $link: cid }, mimeType: req.headers['content-type'], size: body.byteLength } })
			}
		}
		send(res, 404, { error: 'NotFound' })
	})
	await new Promise<void>((resolve) => pds.listen(0, '127.0.0.1', resolve))
	pdsUrl = `http://127.0.0.1:${(pds.address() as AddressInfo).port}`
})

afterAll(() => new Promise<void>((resolve) => pds.close(() => resolve())))

afterEach(() => {
	vi.restoreAllMocks()
	committed.clear()
	uploads.length = 0
	getBlobStatus = []
})

async function client() {
	const c = new AtprotoClient(pdsUrl)
	await c.login('catalogue.test', 'pw')
	return c
}

describe('AtprotoClient blob uploads', () => {
	const held = new TextEncoder().encode('already in blocks/')
	const fresh = new TextEncoder().encode('never seen')

	test('uploadBlob skips a blob the repo already holds', async () => {
		committed.set(computeBlobCid(held), { mimeType: 'image/jpeg', size: held.byteLength })
		const c = await client()
		expect(await c.uploadBlob(held, 'image/jpeg')).toEqual({ ref: { $link: computeBlobCid(held) }, mimeType: 'image/jpeg', size: held.byteLength })
		expect(uploads).toEqual([])
	})

	test('uploadBlob uploads a blob the repo lacks', async () => {
		const c = await client()
		expect((await c.uploadBlob(fresh, 'image/jpeg')).ref.$link).toBe(computeBlobCid(fresh))
		expect(uploads).toEqual([computeBlobCid(fresh)])
	})

	test('uploadBlobOnce skips a held blob and uploads a missing one', async () => {
		committed.set(computeBlobCid(held), { mimeType: 'image/jpeg', size: held.byteLength })
		const c = await client()
		await c.uploadBlobOnce(held, 'image/jpeg')
		await c.uploadBlobOnce(fresh, 'image/jpeg')
		expect(uploads).toEqual([computeBlobCid(fresh)])
	})

	test('uploads when the check fails', async () => {
		vi.spyOn(console, 'warn').mockImplementation(() => {})
		getBlobStatus = [403]
		const c = await client()
		await c.uploadBlobOnce(held, 'image/jpeg')
		expect(uploads).toEqual([computeBlobCid(held)])
	})

	test('uploadBlob waits out a rate-limited check, then skips', async () => {
		vi.spyOn(console, 'warn').mockImplementation(() => {})
		committed.set(computeBlobCid(held), { mimeType: 'image/jpeg', size: held.byteLength })
		getBlobStatus = [429]
		const c = await client()
		await c.uploadBlob(held, 'image/jpeg')
		expect(uploads).toEqual([])
	})

	test('uploadBlobOnce gives up on a rate-limited check without uploading', async () => {
		getBlobStatus = [429]
		const c = await client()
		await expect(c.uploadBlobOnce(fresh, 'image/jpeg')).rejects.toBeInstanceOf(BlobCheckRateLimitedError)
		expect(uploads).toEqual([])
	})
})
