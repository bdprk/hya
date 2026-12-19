// Compare emitted declarations, not implementation or documentation text.
import { execFileSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve, sep } from 'node:path'
import ts from '../../packages/hya-tui-sdk/node_modules/typescript/lib/typescript.js'

const root = 'packages/hya-tui-sdk/src'
// Only the new declaration may accept an old call shape. Never strip optional
// parameters from the baseline: deleting one would break callers that pass it.
function* earlierSignatures(node: ts.Node) {
  const callable = ts.isPropertySignature(node) || ts.isPropertyDeclaration(node)
    || ts.isVariableDeclaration(node) || ts.isTypeAliasDeclaration(node) ? node.type : node
  if (!callable || !ts.isFunctionLike(callable)) return
  const removed = new Set<ts.Node>()
  for (const param of [...callable.parameters].reverse()) {
    if (!param.questionToken) break
    removed.add(param)
    const result = ts.transform(node, [context => {
      const visit: ts.Visitor = child => removed.has(child) ? undefined : ts.visitEachChild(child, visit, context)
      return root => ts.visitEachChild(root, visit, context)
    }])
    yield result.transformed[0]
    result.dispose()
  }
}

interface Surface {
  api: Set<string>
  interfaceMemberKeys: Set<string>
  requiredInterfaceMembers: { key: string; decl: string }[]
  parameters: Map<string, string>
}

function isOptionalMember(member: ts.Node) {
  return Boolean((member as { questionToken?: ts.Node }).questionToken)
}

// Default parameter values are observable behavior even though declarations
// only show `param?: T`. Record them so changing an existing default is caught
// while body, comment and private-helper changes stay ignored.
function collectDefaults(source: ts.SourceFile, record: (key: string, value: string) => void) {
  const exported = (node: ts.Node) => ts.canHaveModifiers(node)
    && Boolean(ts.getModifiers(node)?.some(m => m.kind === ts.SyntaxKind.ExportKeyword))
  const parameters = (owner: string, list: ts.NodeArray<ts.ParameterDeclaration> | undefined) => {
    list?.forEach((param, index) => record(`${owner}#${index}`, param.initializer?.getText(source) ?? ''))
  }
  const visit = (node: ts.Node) => {
    if (ts.isFunctionDeclaration(node) && exported(node)) {
      parameters(`function ${node.name?.text ?? 'default'}`, node.parameters)
    } else if (ts.isVariableStatement(node) && exported(node)) {
      for (const declaration of node.declarationList.declarations) {
        const init = declaration.initializer
        if (init && (ts.isArrowFunction(init) || ts.isFunctionExpression(init)) && ts.isIdentifier(declaration.name)) {
          parameters(`const ${declaration.name.text}`, init.parameters)
        }
      }
    } else if (ts.isClassDeclaration(node) && exported(node)) {
      const owner = `class ${node.name?.text ?? 'default'}`
      for (const member of node.members) {
        if (ts.isConstructorDeclaration(member)) parameters(`${owner}.constructor`, member.parameters)
        else if (ts.isMethodDeclaration(member) && member.name) parameters(`${owner}.${member.name.getText(source)}`, member.parameters)
      }
    }
    ts.forEachChild(node, visit)
  }
  visit(source)
}

function surface(dir: string, compatible?: Set<string>): Surface {
  const sourceRoot = resolve(dir, root)
  const program = ts.createProgram([resolve(sourceRoot, 'index.ts')], {
    strict: true, exactOptionalPropertyTypes: true, declaration: true, emitDeclarationOnly: true,
    module: ts.ModuleKind.ESNext, moduleResolution: ts.ModuleResolutionKind.Bundler,
    target: ts.ScriptTarget.ESNext, types: [], skipLibCheck: true,
  })
  const api = new Set<string>()
  const interfaceMemberKeys = new Set<string>()
  const requiredInterfaceMembers: { key: string; decl: string }[] = []
  const parameters = new Map<string, string>()
  const print = ts.createPrinter({ removeComments: true })
  const result = program.emit(undefined, (file, data) => {
    const source = ts.createSourceFile(file, data, ts.ScriptTarget.ESNext, true)
    for (const node of source.statements) {
      if (ts.isImportDeclaration(node)) continue
      const text = (n: ts.Node) => print.printNode(ts.EmitHint.Unspecified, n, source)
      const add = (name: string, n: ts.Node) => {
        const record = (target: Set<string>, signature: ts.Node) => {
          const decl = `${name}: ${text(signature)}`
          target.add(decl)
          if (ts.getJSDocDeprecatedTag(n)) target.add(`deprecated ${decl}`)
        }
        record(api, n)
        if (compatible) for (const old of earlierSignatures(n)) record(compatible, old)
      }
      if (ts.isInterfaceDeclaration(node) || ts.isClassDeclaration(node)) {
        const name = text(node).split('{', 1)[0].trim()
        api.add(name)
        if (ts.getJSDocDeprecatedTag(node)) api.add(`deprecated ${name}`)
        for (const member of node.members) {
          if (ts.getCombinedModifierFlags(member) & ts.ModifierFlags.Private) continue
          add(name, member)
          if (ts.isInterfaceDeclaration(node)) {
            const named = member as ts.NamedDeclaration
            const key = `${name}#${named.name ? named.name.getText(source) : text(member)}`
            interfaceMemberKeys.add(key)
            // Adding a required interface member breaks existing implementers.
            if (!isOptionalMember(member)) requiredInterfaceMembers.push({ key, decl: `${name}: ${text(member)}` })
          }
        }
      } else if (ts.isVariableStatement(node)) {
        for (const variable of node.declarationList.declarations) {
          if (variable.name.getText(source) !== 'TUI_EXTENSION_SDK_VERSION') add('const', variable)
        }
      } else add('declaration', node)
    }
  })
  if (result.emitSkipped || !api.size || result.diagnostics.length) throw Error('failed to emit SDK declarations')
  for (const source of program.getSourceFiles()) {
    const file = resolve(source.fileName)
    if (!source.isDeclarationFile && (file === sourceRoot || file.startsWith(sourceRoot + sep))) {
      collectDefaults(source, (key, value) => parameters.set(key, value))
    }
  }
  return { api, interfaceMemberKeys, requiredInterfaceMembers, parameters }
}

export function checkCompatibility(previous: string, current: string, kind: string) {
  const compatible = new Set<string>()
  const before = surface(previous), after = surface(current, compatible)
  for (const api of before.api) if (!after.api.has(api) && !compatible.has(api)) throw Error(`SDK major required: removed or modified ${api}`)
  for (const member of after.requiredInterfaceMembers) {
    const owner = member.key.split('#', 1)[0]
    if (before.api.has(owner) && !before.interfaceMemberKeys.has(member.key)) {
      throw Error(`SDK major required: added required interface member ${member.decl}`)
    }
  }
  for (const [key, value] of before.parameters) if (after.parameters.get(key) !== value) throw Error(`SDK major required: changed default behavior ${key}`)
  if (kind === 'patch') for (const api of after.api) if (!before.api.has(api)) throw Error(`SDK minor required: ${api}`)
  return `TUI SDK declarations: ${before.api.size} → ${after.api.size}`
}

if (import.meta.main) {
  const [base, kind] = process.argv.slice(2)
  const scratch = mkdtempSync(join(tmpdir(), 'tui-sdk-api-'))
  try {
    execFileSync('tar', ['-xf', '-', '-C', scratch], { input: execFileSync('git', ['archive', base, root]) })
    console.log(checkCompatibility(scratch, '.', kind))
  } finally {
    rmSync(scratch, { recursive: true })
  }
}
