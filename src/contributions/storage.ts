import { createHash } from 'node:crypto'
import { readFile, writeFile, rename, unlink, mkdir } from 'node:fs/promises'
import { dirname, join } from 'node:path'

const DEFAULT_DIR = join(process.cwd(), '.happyview-sessions')

export class FileStorage {
	private dir: string

	constructor(dir?: string) {
		this.dir = dir ?? DEFAULT_DIR
	}

	private path(key: string): string {
		const hash = createHash('sha256').update(key).digest('hex').slice(0, 32)
		return join(this.dir, `${hash}.json`)
	}

	async get(key: string): Promise<string | null> {
		try {
			return await readFile(this.path(key), 'utf-8')
		} catch {
			return null
		}
	}

	async set(key: string, value: string): Promise<void> {
		const file = this.path(key)
		await mkdir(dirname(file), { recursive: true, mode: 0o700 })
		// Renamed into place so a file left with looser permissions is replaced at 0600.
		const temp = `${file}.${process.pid}.tmp`
		await writeFile(temp, value, { encoding: 'utf-8', mode: 0o600 })
		await rename(temp, file)
	}

	async delete(key: string): Promise<void> {
		try {
			await unlink(this.path(key))
		} catch {
			// ignore missing
		}
	}
}
