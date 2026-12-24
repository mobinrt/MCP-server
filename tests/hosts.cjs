// Test the real TypeScript host over stdio and a private HTTPS connector.
const https = require("node:https"),
  http = require("node:http"),
  fs = require("node:fs"),
  os = require("node:os"),
  path = require("node:path");
const { execFileSync, execFile } = require("node:child_process");
const assert = require("node:assert/strict");
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "evidence-host-"));
const cert = path.join(dir, "cert.pem"),
  key = path.join(dir, "key.pem");
execFileSync(
  "openssl",
  [
    "req",
    "-newkey",
    "rsa:2048",
    "-nodes",
    "-x509",
    "-days",
    "1",
    "-subj",
    "/CN=localhost",
    "-addext",
    "subjectAltName=IP:127.0.0.1",
    "-keyout",
    key,
    "-out",
    cert,
  ],
  { stdio: "ignore" },
);
const proxy = https.createServer(
  { key: fs.readFileSync(key), cert: fs.readFileSync(cert) },
  (req, res) => {
    const upstream = http.request(
      {
        host: "127.0.0.1",
        port: process.env.EVIDENCE_PORT || 8765,
        path: "/mcp",
        headers: req.headers,
        method: req.method,
      },
      (r) => {
        res.writeHead(r.statusCode, r.headers);
        r.pipe(res);
      },
    );
    upstream.on("error", () => res.end());
    req.pipe(upstream);
  },
);
proxy.listen(0, "127.0.0.1", async () => {
  try {
    const config = path.join(dir, "mcporter.json");
    const compose = [
      "compose",
      "--project-directory",
      process.cwd(),
      "--env-file",
      path.resolve(process.env.COMPOSE_ENV_FILES || ".secrets/demo.env"),
    ];
    if (process.env.COMPOSE_PROJECT_NAME)
      compose.push("-p", process.env.COMPOSE_PROJECT_NAME);
    fs.writeFileSync(
      config,
      JSON.stringify({
        imports: [],
        mcpServers: {
          local: {
            command: "docker",
            args: [
              ...compose,
              "exec",
              "-T",
              "server",
              "python",
              "-m",
              "evidence",
              "stdio",
            ],
          },
          remote: {
            url: "https://127.0.0.1:" + proxy.address().port + "/mcp",
            headers: { Authorization: "Bearer ${EVIDENCE_KEY}" },
          },
        },
      }),
    );
    for (const host of ["local", "remote"]) {
      const { stdout } = await require("node:util").promisify(execFile)(
        "mcporter",
        [
          "--config",
          config,
          "call",
          host + ".search_csv",
          "dataset:places",
          "query:library",
          "--output",
          "json",
        ],
        {
          timeout: 45000,
          env: {
            PATH: process.env.PATH,
            HOME: dir,
            EVIDENCE_KEY: process.env.EVIDENCE_KEY,
            NODE_EXTRA_CA_CERTS: cert,
          },
        },
      );
      assert.match(stdout, /Central Library/);
      console.log(host, "passed");
    }
  } catch (e) {
    console.error(e.message, e.stderr);
    process.exitCode = 1;
  } finally {
    proxy.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
