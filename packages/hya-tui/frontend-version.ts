export const frontendVersion = "0.67.2"
export const minimumBackendVersion = "0.56.0"
const parse = (v: string) => /^(\d+)\.(\d+)\.(\d+)(?:[-+].*)?$/.exec(v)?.slice(1, 4).map(Number)
export function isBackendVersionSupported(version: string): boolean {
  const a = parse(version), m = parse(minimumBackendVersion)
  if (!a || !m) return false
  for (let i = 0; i < 3; i++) if (a[i] !== m[i]) return a[i]! > m[i]!
  return true
}
