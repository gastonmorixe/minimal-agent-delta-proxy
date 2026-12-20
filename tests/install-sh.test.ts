/**
 * `install.sh` against a fake GitHub on 127.0.0.1.
 *
 * The fake answers like github.com for a public repo:
 * `/<repo>/releases/latest` redirects to `/<repo>/releases/tag/<tag>` (or to
 * `/<repo>/releases` when there is no stable release), an asset download
 * redirects to a storage URL, and `/repos/<repo>/releases` on the API gives
 * the release list. The "binary" in each tarball is a sh stub that prints the
 * `delta-proxy --version` line. The cases run under curl and wget (when
 * present), and under sh and dash (when present).
 */

import { afterAll, beforeAll, describe, expect, test } from "bun:test"
import { createHash } from "node:crypto"
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"

const SCRIPT = join(import.meta.dir, "..", "install.sh")
const REPO = "gastonmorixe/minimal-agent-delta-proxy"

/** The release target that install.sh picks on this host. */
function hostTarget(): string {
  let arch = process.arch === "arm64" ? "arm64" : "x64"
  if (process.platform === "darwin") {
    // install.sh picks arm64 under Rosetta, so the stub must match.
    const r = Bun.spawnSync(["sysctl", "-n", "sysctl.proc_translated"])
    if (r.stdout.toString().trim() === "1") arch = "arm64"
    return `darwin-${arch}`
  }
  return `linux-${arch}`
}

const TARGET = hostTarget()
const work = mkdtempSync(join(tmpdir(), "dp-install-sh-"))

function sha256(data: Uint8Array): string {
  return createHash("sha256").update(data).digest("hex")
}

/** A tar.gz with a stub `delta-proxy` and a README.md, made with tar(1). */
function tarball(label: string, channel: string): Uint8Array {
  const dir = mkdtempSync(join(work, "stage-"))
  writeFileSync(
    join(dir, "delta-proxy"),
    `#!/bin/sh\ncase "$1" in --version|-V|version) echo "delta-proxy ${label} (abc1234 2026-12-20 ${TARGET} ${channel})"; exit 0 ;; esac\necho "stub: serve" >&2\nexit 9\n`,
  )
  chmodSync(join(dir, "delta-proxy"), 0o755)
  writeFileSync(join(dir, "README.md"), "# delta-proxy\n")
  const out = join(dir, "out.tar.gz")
  const r = Bun.spawnSync(["tar", "-czf", out, "-C", dir, "delta-proxy", "README.md"])
  if (r.exitCode !== 0) throw new Error(`tar failed: ${r.stderr.toString()}`)
  return new Uint8Array(readFileSync(out))
}

interface Served {
  readonly tag: string
  readonly prerelease: boolean
  readonly draft: boolean
  readonly assets: Map<string, Uint8Array>
}

function release(
  tag: string,
  opts: { prerelease?: boolean; draft?: boolean; badSum?: boolean } = {},
): Served {
  const label = tag.slice(1)
  const prerelease = opts.prerelease ?? false
  const tgz = tarball(label, prerelease ? "nightly" : "stable")
  const name = `delta-proxy-${label}-${TARGET}.tar.gz`
  const sums = `${opts.badSum ? "0".repeat(64) : sha256(tgz)}  ${name}\n`
  return {
    tag,
    prerelease,
    draft: opts.draft ?? false,
    assets: new Map([
      [name, tgz],
      ["SHA256SUMS", new TextEncoder().encode(sums)],
    ]),
  }
}

let releases: Served[] = []
const seen: { path: string; auth: string | null }[] = []
let server: ReturnType<typeof Bun.serve>
let base = ""

function releaseJson(r: Served, id: number): unknown {
  // GitHub's key order: url, ..., tag_name, name, draft, prerelease, ..., assets.
  return {
    url: `${base}/repos/${REPO}/releases/${id}`,
    id,
    author: { login: "x", url: `${base}/users/x` },
    tag_name: r.tag,
    name: `delta-proxy ${r.tag}, built`,
    draft: r.draft,
    prerelease: r.prerelease,
    assets: [...r.assets.keys()].map((name, i) => ({ id: id * 10 + i, name })),
    body: "notes, with commas {and braces}",
  }
}

beforeAll(() => {
  server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(req) {
      const url = new URL(req.url)
      const p = url.pathname
      seen.push({ path: p, auth: req.headers.get("authorization") })
      const pub = releases.filter((r) => !r.draft)
      const redirect = (to: string): Response =>
        new Response(null, { status: 302, headers: { location: `${base}${to}` } })
      if (p === `/${REPO}/releases/latest`) {
        const r = pub.find((x) => !x.prerelease)
        return redirect(r ? `/${REPO}/releases/tag/${r.tag}` : `/${REPO}/releases`)
      }
      if (p === `/${REPO}/releases` || p.startsWith(`/${REPO}/releases/tag/`)) {
        return new Response("<html>release page</html>", {
          headers: { "content-type": "text/html" },
        })
      }
      const dl = new RegExp(`^/${REPO}/releases/download/([^/]+)/([^/]+)$`, "u").exec(p)
      if (dl) {
        const r = pub.find((x) => x.tag === decodeURIComponent(dl[1] ?? ""))
        if (!r?.assets.has(decodeURIComponent(dl[2] ?? ""))) {
          return new Response("Not Found", { status: 404 })
        }
        return redirect(`/storage/${dl[1]}/${dl[2]}`)
      }
      const st = /^\/storage\/([^/]+)\/([^/]+)$/u.exec(p)
      if (st) {
        const r = pub.find((x) => x.tag === decodeURIComponent(st[1] ?? ""))
        const data = r?.assets.get(decodeURIComponent(st[2] ?? ""))
        return data
          ? new Response(data as Uint8Array<ArrayBuffer>)
          : new Response("Not Found", { status: 404 })
      }
      if (p === `/repos/${REPO}/releases`) {
        return Response.json(releases.map((r, i) => releaseJson(r, i + 1)))
      }
      return new Response("unrouted", { status: 500 })
    },
  })
  base = `http://127.0.0.1:${server.port}`
})

afterAll(async () => {
  await server.stop(true)
  rmSync(work, { recursive: true, force: true })
})

interface RunResult {
  readonly code: number
  readonly out: string
  readonly home: string
  readonly prefix: string
}

async function run(
  args: string[],
  opts: {
    http?: string
    shell?: string
    env?: Record<string, string>
    home?: string
    script?: string
  } = {},
): Promise<RunResult> {
  const home = opts.home ?? mkdtempSync(join(work, "home-"))
  const prefix = join(home, ".local", "bin")
  // Async spawn: a sync one would block the event loop that serves the fake.
  const proc = Bun.spawn([opts.shell ?? "sh", opts.script ?? SCRIPT, ...args], {
    env: {
      PATH: process.env.PATH ?? "/usr/bin:/bin",
      HOME: home,
      DELTA_PROXY_INSTALL_BASE: base,
      DELTA_PROXY_INSTALL_API: base,
      DELTA_PROXY_INSTALL_HTTP: opts.http ?? "curl",
      ...opts.env,
    },
    stdout: "pipe",
    stderr: "pipe",
    timeout: 30_000,
  })
  const [out, err] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
  ])
  return { code: await proc.exited, out: `${out}${err}`, home, prefix }
}

const STABLE = "v0.2.0"
const NIGHTLY = "v0.2.0-nightly.20261220T174200Z"

function standardReleases(): Served[] {
  return [
    release("v0.3.0-nightly.20261221T000000Z", { prerelease: true, draft: true }),
    release("v0.2.0-rc.1", { prerelease: true }),
    release(NIGHTLY, { prerelease: true }),
    release("v0.2.0-nightly.20261219T120000Z", { prerelease: true }),
    release(STABLE),
    release("v0.1.0"),
  ]
}

const clients = ["curl", "wget"].filter((c) => Bun.which(c) !== null)
const shells = ["sh", "dash"].filter((s) => Bun.which(s) !== null)
const enabled = process.platform !== "win32" && Bun.which("tar") !== null && clients.length > 0
const isRoot = typeof process.getuid === "function" && process.getuid() === 0

if (Bun.which("wget") === null) {
  console.warn("install-sh.test.ts: wget is not installed, the wget cases are skipped")
}
if (Bun.which("dash") === null) {
  console.warn("install-sh.test.ts: dash is not installed, the dash cases are skipped")
}

describe.skipIf(!enabled)("install.sh", () => {
  for (const shell of shells) {
    for (const http of clients) {
      test(`${shell} + ${http}: stable via the releases/latest redirect`, async () => {
        releases = standardReleases()
        seen.length = 0
        const r = await run([], { http, shell })
        try {
          expect(r.out).toContain(`delta-proxy 0.2.0 (abc1234 2026-12-20 ${TARGET} stable)`)
          expect(r.code).toBe(0)
          expect(readFileSync(join(r.prefix, "delta-proxy"), "utf8")).toContain("0.2.0 ")
          expect(existsSync(join(r.prefix, ".delta-proxy.new"))).toBe(false)
          // Stable needs no API call.
          expect(seen.some((s) => s.path.startsWith("/repos/"))).toBe(false)
          expect(r.out).toContain("Next steps")
          expect(r.out).toContain("openssl rand -hex 32")
        } finally {
          rmSync(r.home, { recursive: true, force: true })
        }
      })

      test(`${shell} + ${http}: nightly skips drafts and other tags; token only on the API`, async () => {
        releases = standardReleases()
        seen.length = 0
        const r = await run(["--channel", "nightly"], {
          http,
          shell,
          env: { GITHUB_TOKEN: "tok-secret" },
        })
        try {
          expect(r.out).toContain(`delta-proxy ${NIGHTLY.slice(1)} (abc1234`)
          expect(r.code).toBe(0)
          const api = seen.filter((s) => s.path.startsWith("/repos/"))
          expect(api.length).toBe(1)
          expect(api.every((s) => s.auth === "Bearer tok-secret")).toBe(true)
          expect(seen.filter((s) => !s.path.startsWith("/repos/")).every((s) => s.auth === null)).toBe(
            true,
          )
          expect(r.out).not.toContain("tok-secret")
        } finally {
          rmSync(r.home, { recursive: true, force: true })
        }
      })
    }
  }

  test("--version exact (0.1.0, v-prefix, nightly label) wins over --channel", async () => {
    releases = standardReleases()
    const a = await run(["--version", "0.1.0", "--channel", "nightly"])
    const b = await run(["--version=v0.1.0"])
    const c = await run(["--version", NIGHTLY.slice(1)])
    try {
      expect(a.code).toBe(0)
      expect(a.out).toContain("delta-proxy 0.1.0 (abc1234")
      expect(b.code).toBe(0)
      expect(c.code).toBe(0)
      expect(c.out).toContain(`delta-proxy ${NIGHTLY.slice(1)} (`)
      const none = await run(["--version", "9.9.9"])
      expect(none.code).toBe(4)
      rmSync(none.home, { recursive: true, force: true })
    } finally {
      for (const r of [a, b, c]) rmSync(r.home, { recursive: true, force: true })
    }
  })

  test("bad checksum: exit 1, the existing binary is untouched", async () => {
    releases = standardReleases()
    const r = await run(["--version", "0.1.0"])
    expect(r.code).toBe(0)
    const before = readFileSync(join(r.prefix, "delta-proxy"), "utf8")
    releases = [release(STABLE, { badSum: true })]
    const bad = await run([], { home: r.home })
    try {
      expect(bad.code).toBe(1)
      expect(bad.out).toContain("checksum mismatch")
      expect(bad.out).toContain("Nothing was installed")
      expect(readFileSync(join(r.prefix, "delta-proxy"), "utf8")).toBe(before)
      expect(existsSync(join(r.prefix, "delta-proxy.old"))).toBe(false)
      expect(existsSync(join(r.prefix, ".delta-proxy.new"))).toBe(false)
    } finally {
      rmSync(r.home, { recursive: true, force: true })
    }
  })

  test("bad checksum on a fresh host: exit 1, nothing installed", async () => {
    releases = [release(STABLE, { badSum: true })]
    const r = await run([])
    try {
      expect(r.code).toBe(1)
      expect(existsSync(join(r.prefix, "delta-proxy"))).toBe(false)
    } finally {
      rmSync(r.home, { recursive: true, force: true })
    }
  })

  test("no stable release: exit 3, no silent nightly fallback", async () => {
    releases = [release(NIGHTLY, { prerelease: true })]
    const r = await run([])
    try {
      expect(r.code).toBe(3)
      expect(r.out).toContain("no stable release yet, use --channel nightly")
      expect(existsSync(join(r.prefix, "delta-proxy"))).toBe(false)
    } finally {
      rmSync(r.home, { recursive: true, force: true })
    }
  })

  test("no nightly release: exit 4", async () => {
    releases = [release(STABLE), release("v0.3.0-nightly.20261221T000000Z", { prerelease: true, draft: true })]
    const r = await run(["--channel", "nightly"])
    try {
      expect(r.code).toBe(4)
      expect(r.out).toContain("no nightly release")
    } finally {
      rmSync(r.home, { recursive: true, force: true })
    }
  })

  test("re-run upgrades and keeps delta-proxy.old; --uninstall removes both", async () => {
    releases = standardReleases()
    const a = await run(["--version", "0.1.0"])
    expect(a.code).toBe(0)
    const b = await run([], { home: a.home })
    try {
      expect(b.code).toBe(0)
      expect(readFileSync(join(a.prefix, "delta-proxy.old"), "utf8")).toContain("0.1.0 ")
      expect(readFileSync(join(a.prefix, "delta-proxy"), "utf8")).toContain("0.2.0 ")
      const u = await run(["--uninstall"], { home: a.home })
      expect(u.code).toBe(0)
      expect(u.out).toContain("stay")
      expect(existsSync(join(a.prefix, "delta-proxy"))).toBe(false)
      expect(existsSync(join(a.prefix, "delta-proxy.old"))).toBe(false)
    } finally {
      rmSync(a.home, { recursive: true, force: true })
    }
  })

  test("an existing key file is never printed", async () => {
    releases = standardReleases()
    const home = mkdtempSync(join(work, "home-"))
    const keys = join(home, ".minimal-agent", "delta-proxy", "keys")
    mkdirSync(keys, { recursive: true })
    writeFileSync(
      join(keys, "proxy-keys.jsonc"),
      '{ "keys": [ { "name": "a", "key": "deadbeefsecretkey" } ] }\n',
    )
    const r = await run([], { home })
    try {
      expect(r.code).toBe(0)
      expect(r.out).toContain("Your key file exists")
      expect(r.out).not.toContain("deadbeefsecretkey")
    } finally {
      rmSync(home, { recursive: true, force: true })
    }
  })

  test("--prefix and DELTA_PROXY_PREFIX", async () => {
    releases = standardReleases()
    const dir = mkdtempSync(join(work, "prefix-"))
    const dir2 = mkdtempSync(join(work, "prefix-"))
    const a = await run(["--prefix", join(dir, "bin")])
    const b = await run([], { env: { DELTA_PROXY_PREFIX: dir2 } })
    try {
      expect(a.code).toBe(0)
      expect(existsSync(join(dir, "bin", "delta-proxy"))).toBe(true)
      expect(a.out).toContain("is not on PATH")
      expect(b.code).toBe(0)
      expect(existsSync(join(dir2, "delta-proxy"))).toBe(true)
      expect(existsSync(join(a.prefix, "delta-proxy"))).toBe(false)
    } finally {
      for (const d of [dir, dir2, a.home, b.home]) rmSync(d, { recursive: true, force: true })
    }
  })

  test.skipIf(isRoot)("non-writable prefix: exit 5", async () => {
    releases = standardReleases()
    const ro = mkdtempSync(join(work, "ro-"))
    chmodSync(ro, 0o555)
    const a = await run(["--prefix", join(ro, "bin")])
    const b = await run(["--prefix", ro])
    try {
      expect(a.code).toBe(5)
      expect(b.code).toBe(5)
      expect(existsSync(join(ro, "delta-proxy"))).toBe(false)
    } finally {
      chmodSync(ro, 0o755)
      for (const d of [ro, a.home, b.home]) rmSync(d, { recursive: true, force: true })
    }
  })

  test("bad flags: exit 2; --system: exit 2; --help: exit 0 and names exit 3", async () => {
    const bad = await run(["--bogus"])
    const chan = await run(["--channel", "beta"])
    const sys = await run(["--system"])
    const ver = await run(["--version", "1.2"])
    const help = await run(["--help"])
    try {
      expect(bad.code).toBe(2)
      expect(chan.code).toBe(2)
      expect(sys.code).toBe(2)
      expect(sys.out).toContain("service install is not available yet")
      expect(ver.code).toBe(2)
      expect(help.code).toBe(0)
      expect(help.out).toContain("3 no stable release yet")
      expect(help.out).toContain("--no-service")
    } finally {
      for (const r of [bad, chan, sys, ver, help]) rmSync(r.home, { recursive: true, force: true })
    }
  })

  test("--no-service and --yes are accepted", async () => {
    releases = standardReleases()
    const r = await run(["--no-service", "-y"])
    try {
      expect(r.code).toBe(0)
    } finally {
      rmSync(r.home, { recursive: true, force: true })
    }
  })

  test("a hook URL that is not http(s): exit 2", async () => {
    const bad = await run([], { env: { DELTA_PROXY_INSTALL_BASE: "ftp://127.0.0.1/x" } })
    rmSync(bad.home, { recursive: true, force: true })
    expect(bad.code).toBe(2)
  })

  test("the https-only guard is on unless a test hook is set", () => {
    const src = readFileSync(SCRIPT, "utf8")
    expect(src).toContain('PROTO="=https"')
    expect(src).toContain('--proto "$PROTO" --proto-redir "$PROTO" --tlsv1.2')
  })

  test("a cut download runs nothing", async () => {
    releases = standardReleases()
    const full = readFileSync(SCRIPT)
    for (const frac of [0.25, 0.5, 0.75, 0.98]) {
      const cut = join(work, `cut-${frac}.sh`)
      writeFileSync(cut, full.subarray(0, Math.floor(full.length * frac)))
      seen.length = 0
      const r = await run([], { script: cut })
      try {
        expect(existsSync(join(r.prefix, "delta-proxy"))).toBe(false)
        expect(seen.length).toBe(0)
      } finally {
        rmSync(r.home, { recursive: true, force: true })
      }
    }
  })
})
