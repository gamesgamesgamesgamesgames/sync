const METHODS = ['log', 'info', 'warn', 'error'] as const

/** Prefix every console line with an ISO timestamp, for logs that go to a file. */
export function timestampConsole(now: () => Date = () => new Date()): void {
	for (const method of METHODS) {
		const write = console[method].bind(console)
		console[method] = (...args: unknown[]) => (args.length === 0 ? write() : write(now().toISOString(), ...args))
	}
}
