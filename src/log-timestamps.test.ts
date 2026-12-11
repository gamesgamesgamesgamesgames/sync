import { afterEach, describe, expect, test, vi } from 'vitest'
import { timestampConsole } from './log-timestamps.js'

describe('timestampConsole', () => {
	const originals = { log: console.log, info: console.info, warn: console.warn, error: console.error }

	afterEach(() => {
		Object.assign(console, originals)
	})

	test('prefixes each line with an ISO timestamp and leaves blank lines blank', () => {
		const log = vi.fn()
		const error = vi.fn()
		Object.assign(console, { log, error })
		timestampConsole(() => new Date('2026-12-12T00:00:01Z'))
		console.log('[sync] game: done', 3)
		console.error('[!] failed')
		console.log()
		expect(log.mock.calls).toEqual([['2026-12-12T00:00:01.000Z', '[sync] game: done', 3], []])
		expect(error.mock.calls).toEqual([['2026-12-12T00:00:01.000Z', '[!] failed']])
	})
})
