import { expect, test } from 'bun:test'
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { checkCompatibility } from './sdk_tui_compat'

function compare(before: string, after: string, kind = 'minor') {
  const dir = mkdtempSync(join(tmpdir(), 'tui-sdk-signature-'))
  function fixture(name: string, source: string) {
    const root = join(dir, name)
    const src = join(root, 'packages/hya-tui-sdk/src')
    mkdirSync(src, { recursive: true })
    writeFileSync(join(src, 'index.ts'), source)
    return root
  }
  try {
    return checkCompatibility(fixture('before', before), fixture('after', after), kind)
  } finally {
    rmSync(dir, { recursive: true })
  }
}

const api = (args: string) => `
  export interface Fs { readonly read: (${args}) => string; write(${args}): void }
  export type Reader = (${args}) => string
  export declare function read(${args}): string
  export const copy = (${args}) => path
`
const original = api('path: string')
const extended = api('path: string, encoding?: string, limit?: number')

test('appending optional arguments requires minor, not patch or major', () => {
  expect(() => compare(original, extended)).not.toThrow()
  expect(() => compare(original, extended, 'patch')).toThrow('SDK minor required')
  expect(() => compare(extended, extended, 'patch')).not.toThrow()
}, 30_000)

test('minor cannot remove, reorder or change existing arguments or alter the result', () => {
  for (const [before, after] of [
    [extended, original],
    [original, api('path: string, encoding: string | undefined')],
    [original, api('path: number, encoding?: string')],
    [extended, api('path: string, mode?: number, encoding?: string, limit?: number')],
    [original, api('path: string, required: string')],
    [original, extended.replace('=> string', '=> number')],
  ]) expect(() => compare(before, after)).toThrow('SDK major required')
}, 30_000)

test('patch cannot add declarations or change any API surface', () => {
  expect(() => compare(original, original + '\nexport declare const extra: number', 'patch')).toThrow('SDK minor required')
  expect(() => compare(original, original, 'patch')).not.toThrow()
}, 30_000)

const iface = (members: string) => `export interface Fs { ${members} }`
const requiredRead = 'readonly read: (path: string) => string'

test('interface additions: optional members are minor, required members are major', () => {
  const base = iface(requiredRead)
  const optional = iface(`${requiredRead}; readonly mode?: string; reset?(): void`)
  const required = iface(`${requiredRead}; readonly mode: string`)
  const requiredMethod = iface(`${requiredRead}; reset(): void`)
  expect(() => compare(base, `${base}\nexport interface Logger { log(message: string): void }`)).not.toThrow()
  expect(() => compare(base, optional)).not.toThrow()
  expect(() => compare(base, optional, 'patch')).toThrow('SDK minor required')
  expect(() => compare(optional, base)).toThrow('SDK major required')
  expect(() => compare(base, required)).toThrow('SDK major required: added required interface member')
  expect(() => compare(base, required, 'patch')).toThrow('SDK major required: added required interface member')
  expect(() => compare(base, requiredMethod)).toThrow('SDK major required: added required interface member')
}, 30_000)

test('deprecated APIs must stay and trigger minor, never removal', () => {
  const read = 'export declare function read(path: string): string'
  const deprecated = `/** @deprecated use open */\n${read}`
  expect(() => compare(read, deprecated)).not.toThrow()
  expect(() => compare(read, deprecated, 'patch')).toThrow('SDK minor required')
  expect(() => compare(deprecated, 'export const x = 1', 'minor')).toThrow('SDK major required')
  expect(() => compare(`${read}\nexport declare function open(path: string): string`, deprecated, 'minor')).toThrow('SDK major required')
}, 30_000)

test('implementation, comments and private helpers do not affect API compatibility', () => {
  const before = `
    // old comment
    export interface Fs { readonly read: (path: string) => string }
    interface Internal { hidden: number }
    export function read(path: string) { return path.trim() }
    export const copy = (path: string) => path
  `
  const after = `
    /** new documentation only */
    export interface Fs { /** member doc */ readonly read: (path: string) => string }
    interface Internal { hidden: string }
    const helper = 42
    export function read(path: string) { return path.toUpperCase().trim() }
    export const copy = (path: string) => path + helper
  `
  expect(() => compare(before, after, 'patch')).not.toThrow()
}, 30_000)

const defaultValue = (value: string) =>
  `export function read(path: string, encoding = ${value}): string { return path + encoding }`

test('changing existing default behavior requires major even with identical declarations', () => {
  const utf8 = defaultValue('"utf8"')
  const latin1 = defaultValue('"latin1"')
  expect(() => compare(utf8, utf8, 'patch')).not.toThrow()
  expect(() => compare(utf8, latin1)).toThrow('SDK major required: changed default behavior')
  expect(() => compare(utf8, latin1, 'patch')).toThrow('SDK major required: changed default behavior')
}, 30_000)

test('new optional parameter with a default is minor but can leave old behavior intact', () => {
  const base = 'export function read(path: string): string { return path }'
  const extendedFn = 'export function read(path: string, encoding = "utf8"): string { return encoding && path || path }'
  expect(() => compare(base, extendedFn)).not.toThrow()
  expect(() => compare(base, extendedFn, 'patch')).toThrow('SDK minor required')
  expect(() => compare(extendedFn, base)).toThrow('SDK major required')
}, 30_000)
