import { afterAll, afterEach, beforeAll, describe, expect, test } from 'vitest'
import http from 'node:http'
import type { AddressInfo } from 'node:net'
import { AtprotoClient } from './client.js'
import { blobCid } from './blobs.js'

const DID = 'did:web:catalogue.test'
const committed = new Map<string, string>()
const uploads: string[] = []
let getBlobStatus: number | undefined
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
				if (getBlobStatus) return send(res, getBlobStatus, { error: 'InternalServerError' })
				const mimeType = url.searchParams.get('did') === DID ? committed.get(url.searchParams.get('cid')!) : undefined
				if (!mimeType) return send(res, 400, { error: 'BlobNotFound', message: 'Blob not found' })
				res.writeHead(200, { 'content-type': mimeType })
				return res.end(Buffer.alloc(64))
			}
			case '/xrpc/com.atproto.repo.uploadBlob': {
				const cid = blobCid(body)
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
	committed.clear()
	uploads.length = 0
	getBlobStatus = undefined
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
		committed.set(blobCid(held), 'image/jpeg')
		const c = await client()
		expect(await c.uploadBlob(held, 'image/jpeg')).toEqual({ ref: { $link: blobCid(held) }, mimeType: 'image/jpeg', size: held.byteLength })
		expect(uploads).toEqual([])
	})

	test('uploadBlob uploads a blob the repo lacks', async () => {
		const c = await client()
		expect((await c.uploadBlob(fresh, 'image/jpeg')).ref.$link).toBe(blobCid(fresh))
		expect(uploads).toEqual([blobCid(fresh)])
	})

	test('uploadBlobOnce skips a held blob and uploads a missing one', async () => {
		committed.set(blobCid(held), 'image/jpeg')
		const c = await client()
		await c.uploadBlobOnce(held, 'image/jpeg')
		await c.uploadBlobOnce(fresh, 'image/jpeg')
		expect(uploads).toEqual([blobCid(fresh)])
	})

	test('uploads when the check fails', async () => {
		getBlobStatus = 403
		const c = await client()
		await c.uploadBlobOnce(held, 'image/jpeg')
		expect(uploads).toEqual([blobCid(held)])
	})
})
