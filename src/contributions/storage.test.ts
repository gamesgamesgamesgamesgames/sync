import { chmod, mkdtemp, readdir, rm, stat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from 'vitest'
import { FileStorage } from './storage.js'

describe('FileStorage', () => {
	let root: string

	beforeEach(async () => {
		root = await mkdtemp(join(tmpdir(), 'file-storage-'))
	})

	afterEach(async () => {
		await rm(root, { recursive: true, force: true })
	})

	const mode = async (path: string) => (await stat(path)).mode & 0o777

	test('keeps sessions readable by their owner only', async () => {
		const dir = join(root, 'sessions')
		const storage = new FileStorage(dir)
		await storage.set('did:plc:example', '{"session":1}')

		const [file] = await readdir(dir)
		expect(await mode(dir)).toBe(0o700)
		expect(await mode(join(dir, file))).toBe(0o600)
		expect(await storage.get('did:plc:example')).toBe('{"session":1}')
	})

	test('tightens a session file that was written with looser permissions', async () => {
		const storage = new FileStorage(root)
		await storage.set('did:plc:example', 'old')
		const [file] = await readdir(root)
		await chmod(join(root, file), 0o644)

		await storage.set('did:plc:example', 'new')

		expect(await readdir(root)).toEqual([file])
		expect(await mode(join(root, file))).toBe(0o600)
		expect(await storage.get('did:plc:example')).toBe('new')
	})
})
