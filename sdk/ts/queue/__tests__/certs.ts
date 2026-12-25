/** Ephemeral CA, server and client certificates for the TLS tests. */
// @peculiar/x509 depends on tsyringe which requires Reflect metadata.
import "reflect-metadata";

import * as x509 from "@peculiar/x509";

// ── Cert generation ───────────────────────────────────────────────────────────

export interface TestCerts {
  caPem: string;
  serverCertPem: string;
  serverKeyPem: string;
  clientCertPem: string;
  clientKeyPem: string;
}

function toPem(label: string, der: ArrayBuffer): string {
  const b64 = Buffer.from(der).toString("base64");
  const lines = b64.match(/.{1,64}/g)!.join("\n");
  return `-----BEGIN ${label}-----\n${lines}\n-----END ${label}-----\n`;
}

export async function generateTestCerts(): Promise<TestCerts> {
  const alg = { name: "ECDSA", namedCurve: "P-256" };

  const caKeys = await crypto.subtle.generateKey(alg, true, ["sign", "verify"]);
  const caCert = await x509.X509CertificateGenerator.createSelfSigned({
    keys: caKeys,
    name: "CN=Test CA",
    notBefore: new Date("2020-01-01"),
    notAfter: new Date("2099-12-31"),
    signingAlgorithm: { name: "ECDSA", hash: "SHA-256" },
    extensions: [new x509.BasicConstraintsExtension(true, undefined, true)],
  });

  const serverKeys = await crypto.subtle.generateKey(alg, true, [
    "sign",
    "verify",
  ]);
  const serverCert = await x509.X509CertificateGenerator.create({
    subject: "CN=localhost",
    issuer: caCert.subject,
    publicKey: serverKeys.publicKey,
    signingKey: caKeys.privateKey,
    notBefore: new Date("2020-01-01"),
    notAfter: new Date("2099-12-31"),
    signingAlgorithm: { name: "ECDSA", hash: "SHA-256" },
    extensions: [
      new x509.SubjectAlternativeNameExtension([
        { type: "dns", value: "localhost" },
        { type: "ip", value: "127.0.0.1" },
      ]),
      new x509.ExtendedKeyUsageExtension([
        "1.3.6.1.5.5.7.3.1",
        "1.3.6.1.5.5.7.3.2",
      ]),
    ],
  });

  const clientKeys = await crypto.subtle.generateKey(alg, true, [
    "sign",
    "verify",
  ]);
  const clientCert = await x509.X509CertificateGenerator.create({
    subject: "CN=client",
    issuer: caCert.subject,
    publicKey: clientKeys.publicKey,
    signingKey: caKeys.privateKey,
    notBefore: new Date("2020-01-01"),
    notAfter: new Date("2099-12-31"),
    signingAlgorithm: { name: "ECDSA", hash: "SHA-256" },
    extensions: [
      new x509.ExtendedKeyUsageExtension(["1.3.6.1.5.5.7.3.2"]),
    ],
  });

  const serverKeyDer = await crypto.subtle.exportKey(
    "pkcs8",
    serverKeys.privateKey,
  );
  const clientKeyDer = await crypto.subtle.exportKey(
    "pkcs8",
    clientKeys.privateKey,
  );

  return {
    caPem: caCert.toString("pem"),
    serverCertPem: serverCert.toString("pem"),
    serverKeyPem: toPem("PRIVATE KEY", serverKeyDer),
    clientCertPem: clientCert.toString("pem"),
    clientKeyPem: toPem("PRIVATE KEY", clientKeyDer),
  };
}
