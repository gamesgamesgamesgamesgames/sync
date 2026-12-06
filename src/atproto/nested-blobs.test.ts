import { describe, test, expect, vi, afterEach } from 'vitest'
import { AtprotoClient } from './client.js'
import { toPlainJson } from './lex-json.js'
import { mapGame } from './mapping.js'
import { diffGameRecord, pickContributableFields } from '../contributions/diff.js'
import type { IGDBClient } from '../igdb/client.js'
import type { StateManager } from '../state.js'

// HAP-671: blobs read through AtpAgent came back from toPlainJson as
// `{ ref, mimeType, size, original: <blob> }` without `$type`, one level more
// on every sync, and those records fail lexicon validation.

const CID = 'bafkreibyrjz5we6wgvgd5tyk6zupy6py5aj3amecplij3movj5xgtulg6a'
const plainBlob = () => ({ $type: 'blob', ref: { $link: CID }, mimeType: 'image/jpeg', size: 23120 })
const brokenLevel = (inner: unknown) => ({ ref: { $link: CID }, size: 23120, mimeType: 'image/jpeg', original: inner })

const storedGame = (blob: unknown = plainBlob()) => ({
	$type: 'games.gamesgamesgamesgames.game',
	name: 'A Game',
	media: [{ blob, width: 1245, height: 1660, mediaType: 'cover', igdbImageId: 'cocv5r' }],
})

const igdbGame = () => ({
	id: 1, name: 'A Game',
	cover: { id: 1, image_id: 'cocv5r', width: 1245, height: 1660 },
}) as never

const noState = { getEntity: () => undefined, hasBlob: () => false, getBlob: () => undefined, setBlob: vi.fn() } as unknown as StateManager

/** A PDS holding one game record, served over real HTTP JSON to a real AtpAgent. */
function fakePds(initial: Record<string, unknown>) {
	let stored = JSON.stringify(initial)
	vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
		const url = String(input instanceof Request ? input.url : input)
		if (!url.includes('com.atproto.repo.getRecord')) throw new Error(`unexpected request ${url}`)
		return new Response(JSON.stringify({ uri: 'at://did:example:catalogue/games.gamesgamesgamesgames.game/r1', cid: CID, value: JSON.parse(stored) }), {
			status: 200, headers: { 'content-type': 'application/json' },
		})
	}))
	return {
		client: new AtprotoClient('https://pds.invalid'),
		read: () => JSON.parse(stored) as Record<string, unknown>,
		/** What accepting a correction does: put the changed fields over the record. */
		apply: (changes: Record<string, unknown>) => { stored = JSON.stringify({ ...JSON.parse(stored), ...changes }) },
	}
}

/** One ordinary sync of the game: read, map with existing media, diff, write the diff. */
async function syncOnce(pds: ReturnType<typeof fakePds>) {
	const existing = await pds.client.getRecord('games.gamesgamesgamesgames.game', 'r1')
	const igdb = { downloadImage: vi.fn() } as unknown as IGDBClient
	const record = await mapGame(igdbGame(), igdb, {} as never, noState, {
		existingMedia: existing?.media as Array<Record<string, unknown>>,
	})
	expect(igdb.downloadImage).not.toHaveBeenCalled()
	const changes = diffGameRecord(pickContributableFields(record), pds.read())
	pds.apply(changes)
	return changes
}

afterEach(() => { vi.unstubAllGlobals() })

describe('media blobs across repeated syncs (HAP-671)', () => {
	test('getRecord through AtpAgent returns plain blobs', async () => {
		const pds = fakePds(storedGame())
		expect(await pds.client.getRecord('games.gamesgamesgamesgames.game', 'r1')).toEqual(storedGame())
	})

	test('a game synced twice keeps a plain blob and sends no media change', async () => {
		const pds = fakePds(storedGame())
		expect(await syncOnce(pds)).not.toHaveProperty('media')
		expect(await syncOnce(pds)).not.toHaveProperty('media')
		expect(pds.read().media).toEqual(storedGame().media)
	})

	test('an already-nested blob is repaired to its innermost plain blob on the next sync', async () => {
		const nested = brokenLevel(brokenLevel(brokenLevel(brokenLevel(plainBlob()))))
		const pds = fakePds(storedGame(nested))
		const changes = await syncOnce(pds)
		expect(changes).toHaveProperty('media')
		expect(pds.read().media).toEqual(storedGame().media)
		expect(await syncOnce(pds)).not.toHaveProperty('media')
	})
})

describe('toPlainJson with nested blobs', () => {
	test('unwraps a nested blob and restores $type', () => {
		expect(toPlainJson({ blob: brokenLevel(brokenLevel(plainBlob())) })).toEqual({ blob: plainBlob() })
	})

	test('leaves non-blob objects that happen to have an original key alone', () => {
		const value = { original: { name: 'x' }, ref: 'not a blob' }
		expect(toPlainJson(value)).toEqual(value)
	})
})
