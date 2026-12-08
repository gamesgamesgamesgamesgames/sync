import { describe, test, expect } from 'vitest'
import { mapGame } from './mapping.js'
import type { IGDBClient } from '../igdb/client.js'
import type { StateManager } from '../state.js'

const PC = 'at://did:web:catalogue/games.gamesgamesgamesgames.platform/pc'
const MAC = 'at://did:web:catalogue/games.gamesgamesgamesgames.platform/mac'
const PLATFORMS: Record<number, string> = { 6: PC, 14: MAC }

// Platforms already in state, so ensurePlatform never calls IGDB or the PDS.
const state = {
	getEntity: (type: string, id: number) => (type === 'platform' ? PLATFORMS[id] : undefined),
} as unknown as StateManager

function map(igdb: Record<string, unknown>) {
	return mapGame({ id: 1, name: 'Portal 2', ...igdb } as never, {} as IGDBClient, {} as never, state)
}

describe('mapGame multiplayer modes', () => {
	test('writes the platform as platformUri, the lexicon casing', async () => {
		const record = await map({ multiplayer_modes: [{ id: 1, platform: 6, onlinecoopmax: 2 }] })
		const [mode] = record.multiplayerModes as Array<Record<string, unknown>>
		expect(mode).toEqual({ platformUri: PC, onlineCoopMax: 2 })
		expect(mode).not.toHaveProperty('platformURI')
	})

	test("omits IGDB's 0 placeholder counts and keeps real ones", async () => {
		const record = await map({
			multiplayer_modes: [{
				id: 1,
				platform: 6,
				onlinemax: 0,
				offlinemax: 0,
				onlinecoopmax: 2,
				offlinecoopmax: 0,
				campaigncoop: true,
				splitscreen: false,
			}],
		})
		expect(record.multiplayerModes).toEqual([
			{ platformUri: PC, onlineCoopMax: 2, hasCampaignCoop: true, hasSplitscreen: false },
		])
	})

	test('keeps a count of 1 and drops negative or fractional counts', async () => {
		const record = await map({
			multiplayer_modes: [{ id: 1, onlinemax: 1, offlinemax: -1, onlinecoopmax: 2.5 }],
		})
		expect(record.multiplayerModes).toEqual([{ onlineMax: 1 }])
	})

	test('a mode whose platform is not known has no platformUri', async () => {
		const record = await map({ multiplayer_modes: [{ id: 1, offlinemax: 4 }] })
		expect(record.multiplayerModes).toEqual([{ offlineMax: 4 }])
	})
})

describe('mapGame releases', () => {
	test('writes the platform as platformUri, the lexicon casing', async () => {
		const record = await map({
			release_dates: [
				{ id: 1, platform: 6, date: 1303171200 },
				{ id: 2, platform: 14, date: 1303171200 },
			],
		})
		const releases = record.releases as Array<Record<string, unknown>>
		expect(releases.map((r) => r.platformUri)).toEqual([PC, MAC])
		for (const release of releases) expect(release).not.toHaveProperty('platformURI')
	})
})
