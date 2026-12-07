type LogLevel = 'info' | 'warn' | 'error' | 'debug'

const configuredLevel = (process.env.LOG_LEVEL ?? 'info') as LogLevel

const levelPriority: Record<LogLevel, number> = {
  debug: 0,
  info: 1,
  warn: 2,
  error: 3,
}

function shouldLog(level: LogLevel): boolean {
  return levelPriority[level] >= levelPriority[configuredLevel]
}

function formatMessage(level: LogLevel, context: string, message: string): string {
  const timestamp = new Date().toISOString()
  return `[${timestamp}] [${level.toUpperCase().padEnd(5)}] [${context}] ${message}`
}

function log(level: LogLevel, context: string, message: string, error?: unknown): void {
  if (!shouldLog(level)) return

  const formatted = formatMessage(level, context, message)

  if (level === 'error') {
    console.error(formatted)
    if (error instanceof Error) {
      console.error(`  Caused by: ${error.message}`)
      if (error.stack) console.error(error.stack)
    } else if (error !== undefined) {
      console.error('  Extra:', error)
    }
  } else if (level === 'warn') {
    console.warn(formatted)
  } else {
    console.log(formatted)
  }
}

export function createLogger(context: string) {
  return {
    info:  (msg: string)                  => log('info',  context, msg),
    warn:  (msg: string)                  => log('warn',  context, msg),
    debug: (msg: string)                  => log('debug', context, msg),
    error: (msg: string, err?: unknown)   => log('error', context, msg, err),
  }
}
