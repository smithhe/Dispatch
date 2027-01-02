/**
 * Per-worker full stack: the compiled `dispatch-e2e-server` binary plus `vite preview` serving the
 * built web app and proxying `/api` and `/healthz` to it, exactly as a same-origin deployment does.
 */
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { ControlClient } from "./control.ts";

const REPO_ROOT = fileURLToPath(new URL("../../../", import.meta.url));
const WEB_ROOT = path.join(REPO_ROOT, "apps/web");
const FAKE_CLI_DIR = fileURLToPath(new URL("./bin", import.meta.url));

const STARTUP_TIMEOUT_MS = 30_000;
const SHUTDOWN_TIMEOUT_MS = 10_000;
const MAX_LOG_LINES = 400;
/** How often to start over when another process takes the port picked for the web app. */
const MAX_PORT_ATTEMPTS = 5;

interface Readiness {
  app_url: string;
  idp_url: string;
  control_url: string;
}

export interface Stack {
  /** Origin of the web app, as the browser sees it. */
  webOrigin: string;
  /** Direct URL of the Dispatch server behind the preview proxy. */
  appUrl: string;
  idpUrl: string;
  control: ControlClient;
  /** Recent output of both processes, attached to failing tests. */
  logs(): string;
  /** Throws if either process died on its own. */
  assertAlive(): void;
  stop(): Promise<void>;
}

function serverBinary(): string {
  const configured = process.env.DISPATCH_E2E_SERVER_BIN?.trim();
  const targetDir =
    process.env.CARGO_TARGET_DIR?.trim() || path.join(REPO_ROOT, "target");
  const binary =
    configured || path.join(targetDir, "debug", "dispatch-e2e-server");
  if (!existsSync(binary)) {
    throw new Error(
      `dispatch-e2e-server not found at ${binary}. Run \`pnpm build:e2e\` or set DISPATCH_E2E_SERVER_BIN.`,
    );
  }
  return binary;
}

function assertWebBuild(): void {
  if (!existsSync(path.join(WEB_ROOT, "dist/index.html"))) {
    throw new Error("apps/web/dist is missing. Run `pnpm build:e2e`.");
  }
}

/**
 * Asks the OS for a free port. Another process can still take it before `vite preview` does;
 * `--strictPort` turns that into a failure, which `launchStack` answers with a new port.
 */
async function freePort(): Promise<number> {
  const probe = createServer();
  probe.listen(0, "localhost");
  await once(probe, "listening");
  const address = probe.address();
  if (address === null || typeof address === "string") {
    throw new Error("could not allocate a preview port");
  }
  probe.close();
  await once(probe, "close");
  return address.port;
}

/** The port picked for the web app was taken before `vite preview` could listen on it. */
class PortTakenError extends Error {}

const LOOPBACK_HOSTNAMES = new Set(["127.0.0.1", "localhost", "[::1]"]);

function validateReadinessUrl(
  raw: unknown,
  field: keyof Readiness,
  line: string,
): string {
  if (typeof raw !== "string" || raw.length === 0 || raw.trim() !== raw) {
    throw new Error(
      `dispatch-e2e-server announced missing or empty ${field}: ${line}`,
    );
  }
  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    throw new Error(
      `dispatch-e2e-server announced malformed ${field}: ${line}`,
    );
  }
  const authority = /^http:\/\//i.test(raw)
    ? (raw.slice("http://".length).split(/[/?#]/, 1)[0] ?? "")
    : "";
  const explicitPortMatch = authority.match(/:(\d+)$/);
  const port =
    parsed.port !== ""
      ? Number(parsed.port)
      : explicitPortMatch?.[1] === "80"
        ? 80
        : Number.NaN;
  if (
    parsed.protocol !== "http:" ||
    !LOOPBACK_HOSTNAMES.has(parsed.hostname) ||
    !Number.isInteger(port) ||
    port < 1 ||
    port > 65535 ||
    parsed.username !== "" ||
    parsed.password !== ""
  ) {
    throw new Error(
      `dispatch-e2e-server announced invalid ${field} (expected loopback http:// URL with explicit port): ${line}`,
    );
  }
  return raw;
}

/** Reads the server's one-line announcement, or says what was wrong with it. */
function parseReadiness(line: string): Readiness {
  let parsed: unknown;
  try {
    parsed = JSON.parse(line);
  } catch {
    throw new Error(`dispatch-e2e-server announced invalid JSON: ${line}`);
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error(`dispatch-e2e-server announced non-object JSON: ${line}`);
  }
  const record = parsed as Partial<Record<keyof Readiness, unknown>>;
  return {
    app_url: validateReadinessUrl(record.app_url, "app_url", line),
    idp_url: validateReadinessUrl(record.idp_url, "idp_url", line),
    control_url: validateReadinessUrl(record.control_url, "control_url", line),
  };
}

/** The port in a `Local: http://localhost:4173/` line. Vite may print the address instead. */
function announcedPort(line: string): number | undefined {
  const match = /https?:\/\/(?:localhost|127\.0\.0\.1|\[::1\]):(\d+)/.exec(line);
  return match ? Number(match[1]) : undefined;
}

/** A child process whose output is always drained, so a full pipe can never block it. */
class ManagedProcess {
  readonly child: ChildProcess;
  private readonly log: string[] = [];
  private stopping = false;
  private readonly killOnExit = () => this.child.kill("SIGKILL");

  constructor(
    readonly name: string,
    command: string,
    args: string[],
    private readonly options: {
      cwd: string;
      env: NodeJS.ProcessEnv;
      /** Exit codes that mean SIGTERM was handled. */
      cleanExitCodes: number[];
    },
    onStdoutLine?: (line: string) => void,
  ) {
    this.child = spawn(command, args, {
      cwd: options.cwd,
      env: options.env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    for (const stream of [this.child.stdout!, this.child.stderr!]) {
      createInterface({ input: stream }).on("line", (line) => {
        this.record(line);
        if (stream === this.child.stdout) onStdoutLine?.(line);
      });
    }
    this.child.on("error", (error) => this.record(`failed: ${error.message}`));
    // Covers a worker that exits without running fixture teardown.
    process.once("exit", this.killOnExit);
  }

  output(): string {
    return this.log.join("\n");
  }

  get exited(): boolean {
    return this.child.exitCode !== null || this.child.signalCode !== null;
  }

  assertAlive(): void {
    if (this.exited && !this.stopping) {
      throw new Error(
        `${this.name} exited early (code ${this.child.exitCode}, signal ${this.child.signalCode}):\n${this.output()}`,
      );
    }
  }

  /** Ends the process, and throws unless it was still running and then left cleanly. */
  async stop(): Promise<void> {
    process.removeListener("exit", this.killOnExit);
    this.assertAlive();
    if (this.exited) return;
    this.stopping = true;
    const exited = once(this.child, "exit");
    this.child.kill("SIGTERM");
    const timer = setTimeout(() => {
      this.record(`no exit within ${SHUTDOWN_TIMEOUT_MS}ms, sending SIGKILL`);
      this.child.kill("SIGKILL");
    }, SHUTDOWN_TIMEOUT_MS);
    await exited;
    clearTimeout(timer);
    const { exitCode, signalCode } = this.child;
    if (exitCode === null || !this.options.cleanExitCodes.includes(exitCode)) {
      throw new Error(
        `${this.name} did not shut down cleanly (code ${exitCode}, signal ${signalCode}):\n${this.output()}`,
      );
    }
  }

  private record(line: string): void {
    this.log.push(`[${this.name}] ${line}`);
    if (this.log.length > MAX_LOG_LINES) this.log.shift();
  }
}

/** Rejects when `proc` ends or the startup budget runs out before `ready` settles. */
async function whenReady<T>(
  proc: ManagedProcess,
  ready: Promise<T>,
): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      ready,
      // Unlike "exit", "close" waits for the last of the output, which says why it ended.
      once(proc.child, "close").then(() => {
        throw new Error(`${proc.name} exited during startup:\n${proc.output()}`);
      }),
      new Promise<never>((_resolve, reject) => {
        timer = setTimeout(
          () =>
            reject(
              new Error(
                `${proc.name} was not ready within ${STARTUP_TIMEOUT_MS}ms:\n${proc.output()}`,
              ),
            ),
          STARTUP_TIMEOUT_MS,
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

/** Stops both processes and removes the sandbox, each of them even if an earlier step fails. */
async function tearDown(
  preview: ManagedProcess | undefined,
  server: ManagedProcess | undefined,
  sandbox: string,
): Promise<void> {
  try {
    // The proxy goes first: it holds the connections the server would wait for.
    await preview?.stop();
  } finally {
    try {
      await server?.stop();
    } finally {
      await rm(sandbox, { recursive: true, force: true });
    }
  }
}

export async function launchStack(): Promise<Stack> {
  const binary = serverBinary();
  assertWebBuild();
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await launchOnPort(binary, await freePort());
    } catch (error) {
      if (!(error instanceof PortTakenError) || attempt === MAX_PORT_ATTEMPTS) {
        throw error;
      }
    }
  }
}

async function launchOnPort(binary: string, port: number): Promise<Stack> {
  // The server must know the browser-facing origin up front: it is where the identity provider
  // sends the browser back to, and the only origin allowed to mutate with the session cookie. A
  // new port therefore takes a new server too.
  const webOrigin = `http://localhost:${port}`;

  // The server looks for agent CLIs to list their models and skills. It gets an empty home and a
  // PATH with one scripted CLI, so the ones installed on this machine are never started and cannot
  // change results. Its temporary files go in here too, and so are removed with the rest.
  const sandbox = await mkdtemp(path.join(tmpdir(), "dispatch-e2e-home-"));

  let server: ManagedProcess | undefined;
  let preview: ManagedProcess | undefined;
  try {
    const sandboxTmp = path.join(sandbox, "tmp");
    await mkdir(sandboxTmp);

    let announce!: (line: string) => void;
    const announced = new Promise<string>((resolve) => (announce = resolve));
    server = new ManagedProcess(
      "dispatch-e2e-server",
      binary,
      [
        "--web-origin",
        webOrigin,
        "--oidc-redirect-uri",
        `${webOrigin}/api/v1/auth/callback`,
      ],
      {
        cwd: sandbox,
        env: { HOME: sandbox, PATH: FAKE_CLI_DIR, TMPDIR: sandboxTmp },
        cleanExitCodes: [0],
      },
      // Readiness is a single JSON line on stdout; everything else goes to stderr.
      announce,
    );
    const readiness = await whenReady(server, announced.then(parseReadiness));

    let listening!: () => void;
    const previewReady = new Promise<void>((resolve) => (listening = resolve));
    preview = new ManagedProcess(
      "vite-preview",
      process.execPath,
      [
        path.join(WEB_ROOT, "node_modules/vite/bin/vite.js"),
        "preview",
        "--host",
        "localhost",
        "--port",
        String(port),
        "--strictPort",
      ],
      {
        cwd: WEB_ROOT,
        env: {
          ...process.env,
          DISPATCH_SERVER_URL: readiness.app_url,
          // Playwright forces colors on, which would split the URL looked for below.
          FORCE_COLOR: undefined,
          NO_COLOR: "1",
        },
        // Vite handles SIGTERM, then exits with the code a shell would report for it.
        cleanExitCodes: [0, 143],
      },
      (line) => {
        if (announcedPort(line) === port) listening();
      },
    );
    try {
      await whenReady(preview, previewReady);
    } catch (error) {
      if (/EADDRINUSE|Port \d+ is already in use/.test(preview.output())) {
        throw new PortTakenError(`port ${port} was taken`, { cause: error });
      }
      throw error;
    }

    // Proves the whole chain: preview server, proxy, and the intended Dispatch server behind it.
    const health = await fetch(`${webOrigin}/healthz`);
    if (!health.ok) {
      throw new Error(`/healthz through the preview proxy: ${health.status}`);
    }

    const processes = [server, preview];
    return {
      webOrigin,
      appUrl: readiness.app_url,
      idpUrl: readiness.idp_url,
      control: new ControlClient(readiness.control_url),
      logs: () => processes.map((proc) => proc.output()).join("\n"),
      assertAlive: () => processes.forEach((proc) => proc.assertAlive()),
      stop: () => tearDown(preview, server, sandbox),
    };
  } catch (error) {
    // What went wrong first is what matters: a process that failed to start also fails to stop.
    await tearDown(preview, server, sandbox).catch(() => undefined);
    throw error;
  }
}
