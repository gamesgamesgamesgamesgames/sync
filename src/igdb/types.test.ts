import { describe, expect, test } from 'vitest'
import { IGDB_WEBSITE_CATEGORY } from './types.js'

// games.gamesgamesgamesgames.defs#website type knownValues, as of 2026-12-28.
const LEXICON_WEBSITE_TYPES = new Set([
	'official', 'wiki', 'steam', 'gog', 'epicGames', 'itchIo', 'twitter', 'instagram',
	'youtube', 'twitch', 'discord', 'reddit', 'facebook', 'wikipedia', 'bluesky', 'xbox',
	'playstation', 'nintendo', 'meta', 'appleAppStore', 'googlePlay', 'other',
])

describe('IGDB_WEBSITE_CATEGORY', () => {
	test('iPhone and iPad links are App Store links', () => {
		expect(IGDB_WEBSITE_CATEGORY[10]).toBe('appleAppStore')
		expect(IGDB_WEBSITE_CATEGORY[11]).toBe('appleAppStore')
	})

	test('Android links are Google Play links', () => {
		expect(IGDB_WEBSITE_CATEGORY[12]).toBe('googlePlay')
	})

	test('no known IGDB category falls back to other', () => {
		expect(Object.values(IGDB_WEBSITE_CATEGORY)).not.toContain('other')
	})

	test('every mapped value is one the lexicon allows', () => {
		for (const value of Object.values(IGDB_WEBSITE_CATEGORY)) {
			expect(LEXICON_WEBSITE_TYPES.has(value), value).toBe(true)
		}
	})
})
