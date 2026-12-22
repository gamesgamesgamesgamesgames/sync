import { describe, test, expect, vi, afterEach } from 'vitest'
import {
	BlobCheckError,
	BlobCheckRateLimitedError,
	computeBlobCid,
	findBlob,
	parseBlobCid,
	uploadUnlessStored,
	type BlobPresence,
} from './blobs.js'

const REPO = { service: 'https://pds.test', did: 'did:web:catalogue.test' }
const CID = 'bafkreifzjut3te2nhyekklss27nh3k72ysco7y32koao5eei66wof36n5e'
const noWait = { sleep: async () => {} }

afterEach(() => vi.restoreAllMocks())

type Responder = (method: string, url: URL) => Response
function pds(respond: Responder) {
	return vi.fn(async (url: URL, init?: RequestInit) => respond(init?.method ?? 'GET', url))
}
const asFetch = (f: ReturnType<typeof pds>) => f as unknown as typeof fetch
const stored = (length: number, type = 'image/jpeg') =>
	new Response(null, { status: 200, headers: { 'content-type': type, 'content-length': String(length) } })

describe('computeBlobCid', () => {
	test.each([
		['', 'bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku'],
		['hello world', CID],
	])('matches the CID a PDS gives for %j', (text, cid) => {
		expect(computeBlobCid(new TextEncoder().encode(text))).toBe(cid)
	})
})

describe('parseBlobCid', () => {
	test('accepts a raw sha2-256 CIDv1', () => {
		expect(parseBlobCid(CID)).toBe(CID)
	})

	test.each(['bafyA', 'bafyreifzjut3te2nhyekklss27nh3k72ysco7y32koao5eei66wof36n5e', `${CID}a`])('refuses %s', (value) => {
		expect(() => parseBlobCid(value)).toThrow(/not a blob CID/)
	})
})

describe('findBlob', () => {
	test('asks with HEAD through sync.getBlob, without following redirects', async () => {
		const fetchImpl = pds(() => stored(11, 'image/png'))
		expect(await findBlob(REPO, CID, { fetch: asFetch(fetchImpl) })).toEqual({ kind: 'stored', mimeType: 'image/png', size: 11 })
		const [url, init] = fetchImpl.mock.calls[0]!
		expect(`${url.origin}${url.pathname}`).toBe('https://pds.test/xrpc/com.atproto.sync.getBlob')
		expect(url.searchParams.get('did')).toBe(REPO.did)
		expect(url.searchParams.get('cid')).toBe(CID)
		expect(init).toMatchObject({ method: 'HEAD', redirect: 'manual' })
	})

	test.each([404, 405, 501])('falls back to GET when HEAD answers %i', async (status) => {
		const fetchImpl = pds((method) => method === 'HEAD' ? new Response(null, { status }) : stored(11))
		expect(await findBlob(REPO, CID, { fetch: asFetch(fetchImpl) })).toMatchObject({ kind: 'stored', size: 11 })
		expect(fetchImpl.mock.calls.map(([, init]) => init?.method)).toEqual(['HEAD', 'GET'])
	})

	test('drops content-type parameters', async () => {
		const fetchImpl = pds(() => stored(2, 'text/plain; charset=utf-8'))
		expect(await findBlob(REPO, CID, { fetch: asFetch(fetchImpl) })).toMatchObject({ mimeType: 'text/plain' })
	})

	test('leaves the size unknown without content-length', async () => {
		const fetchImpl = pds(() => new Response(null, { status: 200, headers: { 'content-type': 'image/jpeg' } }))
		expect(await findBlob(REPO, CID, { fetch: asFetch(fetchImpl) })).toEqual({ kind: 'stored', mimeType: 'image/jpeg', size: undefined })
	})

	test.each([400, 404])('treats %i as missing', async (status) => {
		const fetchImpl = pds(() => new Response('{"error":"BlobNotFound"}', { status }))
		expect(await findBlob(REPO, CID, { fetch: asFetch(fetchImpl) })).toEqual({ kind: 'missing' })
	})

	test('throws on a redirect instead of following it', async () => {
		const fetchImpl = pds(() => new Response(null, { status: 307, headers: { location: 'https://r2.test/presigned' } }))
		await expect(findBlob(REPO, CID, { fetch: asFetch(fetchImpl) })).rejects.toMatchObject({ status: 307 })
		expect(fetchImpl).toHaveBeenCalledTimes(1)
	})

	test('waits out a rate limit and asks again', async () => {
		let calls = 0
		const sleep = vi.fn(async () => {})
		const fetchImpl = pds(() => ++calls === 1 ? new Response(null, { status: 429, headers: { 'retry-after': '3' } }) : stored(11))
		expect(await findBlob(REPO, CID, { fetch: asFetch(fetchImpl), retry: { sleep } })).toMatchObject({ kind: 'stored' })
		expect(sleep).toHaveBeenCalledWith(3000)
	})

	test('throws a rate-limit error once retries run out', async () => {
		vi.spyOn(console, 'warn').mockImplementation(() => {})
		const fetchImpl = pds(() => new Response(null, { status: 429 }))
		await expect(findBlob(REPO, CID, { fetch: asFetch(fetchImpl), retry: { ...noWait, maxRetries: 2 } })).rejects.toBeInstanceOf(BlobCheckRateLimitedError)
		expect(fetchImpl).toHaveBeenCalledTimes(3)
	})

	test('throws on a server error', async () => {
		const fetchImpl = pds(() => new Response(null, { status: 500 }))
		await expect(findBlob(REPO, CID, { fetch: asFetch(fetchImpl) })).rejects.toBeInstanceOf(BlobCheckError)
	})
})

describe('uploadUnlessStored', () => {
	const data = new TextEncoder().encode('hello world')
	const uploaded = { ref: { $link: computeBlobCid(data) }, mimeType: 'image/jpeg', size: data.byteLength }
	const presence = (p: BlobPresence) => async () => p

	test('skips the upload when the repo holds the same bytes', async () => {
		const find = vi.fn(presence({ kind: 'stored', mimeType: 'image/jpeg', size: data.byteLength }))
		const upload = vi.fn(async () => uploaded)
		expect(await uploadUnlessStored(data, find, upload)).toEqual(uploaded)
		expect(find).toHaveBeenCalledWith(computeBlobCid(data))
		expect(upload).not.toHaveBeenCalled()
	})

	test('uploads when the repo lacks the blob', async () => {
		const upload = vi.fn(async () => uploaded)
		expect(await uploadUnlessStored(data, presence({ kind: 'missing' }), upload)).toEqual(uploaded)
		expect(upload).toHaveBeenCalledTimes(1)
	})

	test.each([undefined, 3])('uploads when the stored size is %s', async (size) => {
		vi.spyOn(console, 'warn').mockImplementation(() => {})
		const upload = vi.fn(async () => uploaded)
		await uploadUnlessStored(data, presence({ kind: 'stored', mimeType: 'image/jpeg', size }), upload)
		expect(upload).toHaveBeenCalledTimes(1)
	})

	test.each([
		['a server error', new BlobCheckError(CID, 502)],
		['a redirect', new BlobCheckError(CID, 307)],
		['a network error', new TypeError('fetch failed')],
		['a timeout', new DOMException('The operation was aborted due to timeout', 'TimeoutError')],
	])('uploads after %s', async (_name, err) => {
		vi.spyOn(console, 'warn').mockImplementation(() => {})
		const upload = vi.fn(async () => uploaded)
		await uploadUnlessStored(data, async () => { throw err }, upload)
		expect(upload).toHaveBeenCalledTimes(1)
	})

	test('never uploads past a rate limit', async () => {
		const upload = vi.fn(async () => uploaded)
		await expect(uploadUnlessStored(data, async () => { throw new BlobCheckRateLimitedError(CID) }, upload)).rejects.toBeInstanceOf(BlobCheckRateLimitedError)
		expect(upload).not.toHaveBeenCalled()
	})

	test('logs check failures once per hundred, not per blob', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
		for (let i = 0; i < 100; i++) {
			await uploadUnlessStored(data, async () => { throw new TypeError('fetch failed') }, async () => uploaded)
		}
		expect(warn.mock.calls.length).toBeGreaterThanOrEqual(1)
		expect(warn.mock.calls.length).toBeLessThanOrEqual(2)
	})
})
