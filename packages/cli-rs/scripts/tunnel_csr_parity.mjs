import assert from "node:assert/strict"
import { createHash } from "node:crypto"
import { spawnSync } from "node:child_process"
import { readFile, writeFile } from "node:fs/promises"
import path from "node:path"
import { pathToFileURL } from "node:url"

const directory = process.env.OPENCODE_TUNNEL_CSR_ORACLE_DIR
assert(directory, "OPENCODE_TUNNEL_CSR_ORACLE_DIR is required")
const sdkSource = process.env.OPENCODE_TUNNEL_SDK_CSR ?? "/data/home/.bun/install/cache/@opentunnel/client@0.6.1@@@1/dist/effect/csr.js"
const expected = JSON.parse(await readFile(path.join(directory, "expected.json"), "utf8"))
assert.equal(typeof expected.hostname, "string")
assert.deepEqual(expected.subjectAltNames, [expected.hostname, `*.${expected.hostname}`])
assert.equal(expected.commonName, expected.hostname)
const { certificateRequest } = await import(pathToFileURL(sdkSource).href)
const keys = await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, true, ["sign", "verify"])
await writeFile(path.join(directory, "sdk-csr.pem"), await certificateRequest(expected.hostname, keys))

function openssl(filename, full) {
  const result = spawnSync("openssl", ["req", "-in", path.join(directory, filename), "-noout", "-verify", ...(full ? ["-text", "-nameopt", "RFC2253"] : [])], { encoding: "utf8", timeout: 10000 })
  assert.ifError(result.error)
  return { status: result.status, text: result.stdout, diagnostic: result.stderr }
}

async function inspect(label) {
  const filename = `${label}-csr.pem`
  const result = openssl(filename, true)
  await writeFile(path.join(directory, `${label}-openssl.log`), result.diagnostic + result.text)
  assert.equal(result.status, 0, result.diagnostic)
  assert.match(result.diagnostic + result.text, /self-signature verify OK/)
  const commonName = result.text.match(/Subject:\s*CN\s*=\s*([^\r\n]+)/)?.[1].trim()
  const names = result.text.match(/X509v3 Subject Alternative Name:\s*\r?\n\s*([^\r\n]+)/)?.[1]
  assert(names, "Missing subject alternative names")
  const subjectAltNames = names.split(/\s*,\s*/).map(value => {
    assert(value.startsWith("DNS:"))
    return value.slice(4)
  })
  const normalized = {
    commonName, subjectAltNames,
    publicKeyAlgorithm: result.text.match(/Public Key Algorithm:\s*(\S+)/)?.[1],
    curve: result.text.match(/ASN1 OID:\s*(\S+)/)?.[1],
    signatureAlgorithm: result.text.match(/Signature Algorithm:\s*(\S+)/)?.[1],
  }
  assert.deepEqual(normalized, { commonName: expected.commonName, subjectAltNames: expected.subjectAltNames,
    publicKeyAlgorithm: "id-ecPublicKey", curve: "prime256v1", signatureAlgorithm: "ecdsa-with-SHA256" })
  const pem = await readFile(path.join(directory, filename), "utf8")
  const encoded = pem.match(/-----BEGIN CERTIFICATE REQUEST-----([\s\S]+?)-----END CERTIFICATE REQUEST-----/)?.[1]
  assert(encoded)
  const bytes = Buffer.from(encoded.replace(/\s/g, ""), "base64")
  const offset = bytes.indexOf(Buffer.from(expected.hostname))
  assert(offset >= 0)
  bytes[offset] ^= 1
  const altered = `-----BEGIN CERTIFICATE REQUEST-----\n${bytes.toString("base64").match(/.{1,64}/g).join("\n")}\n-----END CERTIFICATE REQUEST-----\n`
  await writeFile(path.join(directory, `${label}-tampered.pem`), altered)
  const rejected = openssl(`${label}-tampered.pem`, false)
  assert.match(rejected.diagnostic + rejected.text, /verify failure/i)
  assert(!/self-signature verify OK/.test(rejected.diagnostic + rejected.text))
  return { ...normalized, signatureVerified: true, alteredRequestRejected: true }
}

const native = await inspect("native")
const sdk = await inspect("sdk")
assert.deepEqual(native, sdk)
const digest = bytes => createHash("sha256").update(bytes).digest("hex")
const files = {}
for (const filename of ["native-csr.pem", "sdk-csr.pem", "expected.json", "native-openssl.log", "sdk-openssl.log", "native-tampered.pem", "sdk-tampered.pem"]) {
  files[filename] = digest(await readFile(path.join(directory, filename)))
}
const result = { ok: true, run_id: process.env.OPENCODE_FORMS_RUN_ID, native, sdk, files,
  sdk_source: sdkSource, sdk_source_sha256: digest(await readFile(sdkSource)) }
await writeFile(path.join(directory, "results.json"), JSON.stringify(result, null, 2) + "\n")
console.log(JSON.stringify({ ok: true, native, sdk }))
