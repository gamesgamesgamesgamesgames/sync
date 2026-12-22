import { describe, test, expect, vi, afterEach } from 'vitest'
import { BlobCheckError, blobCid, findBlob, uploadUnlessStored, type BlobCid } from './blobs.js'

const REPO = { service: 'https://pds.test', did: 'did:web:catalogue.test' }

afterEach(() => vi.restoreAllMocks())

describe('blobCid', () => {
	test.each([
		['', 'bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku'],
		['hello world', 'bafkreifzjut3te2nhyekklss27nh3k72ysco7y32koao5eei66wof36n5e'],
	])('matches the CID a PDS gives for %j', (text, cid) => {
		expect(blobCid(new TextEncoder().encode(text))).toBe(cid)
	})
})

describe('findBlob', () => {
	const respond = (response: Response) => vi.fn(async (_url: URL) => response)

	test('asks the repo PDS through sync.getBlob', async () => {
		const fetchImpl = respond(new Response('img', { status: 200, headers: { 'content-type': 'image/png' } }))
		const cid = blobCid(new Uint8Array([1]))
		expect(await findBlob(REPO, cid, fetchImpl as unknown as typeof fetch)).toEqual({ kind: 'stored', mimeType: 'image/png' })
		const url = fetchImpl.mock.calls[0]![0]
		expect(`${url.origin}${url.pathname}`).toBe('https://pds.test/xrpc/com.atproto.sync.getBlob')
		expect(url.searchParams.get('did')).toBe(REPO.did)
		expect(url.searchParams.get('cid')).toBe(cid)
	})

	test('drops content-type parameters', async () => {
		const fetchImpl = respond(new Response('hi', { status: 200, headers: { 'content-type': 'text/plain; charset=utf-8' } }))
		expect(await findBlob(REPO, 'bafy' as BlobCid, fetchImpl as unknown as typeof fetch)).toEqual({ kind: 'stored', mimeType: 'text/plain' })
	})

	test.each([400, 404])('treats %i as missing', async (status) => {
		const fetchImpl = respond(new Response('{"error":"BlobNotFound"}', { status }))
		expect(await findBlob(REPO, 'bafy' as BlobCid, fetchImpl as unknown as typeof fetch)).toEqual({ kind: 'missing' })
	})

	test('throws on anything else', async () => {
		const fetchImpl = respond(new Response('', { status: 502 }))
		await expect(findBlob(REPO, 'bafy' as BlobCid, fetchImpl as unknown as typeof fetch)).rejects.toBeInstanceOf(BlobCheckError)
	})
})

describe('uploadUnlessStored', () => {
	const data = new TextEncoder().encode('hello world')
	const uploaded = { ref: { $link: blobCid(data) }, mimeType: 'image/jpeg', size: data.byteLength }

	test('skips the upload when the repo holds the blob', async () => {
		const find = vi.fn(async () => ({ kind: 'stored' as const, mimeType: 'image/jpeg' }))
		const upload = vi.fn(async () => uploaded)
		expect(await uploadUnlessStored(data, find, upload)).toEqual(uploaded)
		expect(find).toHaveBeenCalledWith(blobCid(data))
		expect(upload).not.toHaveBeenCalled()
	})

	test('uploads when the repo lacks the blob', async () => {
		const upload = vi.fn(async () => uploaded)
		expect(await uploadUnlessStored(data, async () => ({ kind: 'missing' }), upload)).toEqual(uploaded)
		expect(upload).toHaveBeenCalledTimes(1)
	})

	test('uploads when the check fails', async () => {
		vi.spyOn(console, 'warn').mockImplementation(() => {})
		const upload = vi.fn(async () => uploaded)
		await uploadUnlessStored(data, async () => { throw new BlobCheckError(blobCid(data), 502) }, upload)
		expect(upload).toHaveBeenCalledTimes(1)
	})
})
