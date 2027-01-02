/**
 * Per-worker full stack: the compiled `dispatch-e2e-server` binary plus `vite preview` serving the
 * built web app and proxying `/api` and `/healthz` to it, exactly as a same-origin deployment does.
 */
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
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
      `dispatch-e2e-server not found at ${binary}. Run \`cargo build -p dispatch-e2e-server\` or set DISPATCH_E2E_SERVER_BIN.`,
    );
  }
  return binary;
}

function assertWebBuild(): void {
  if (!existsSync(path.join(WEB_ROOT, "dist/index.html"))) {
    throw new Error(
      "apps/web/dist is missing. Run `VITE_API_BASE_URL= pnpm --filter @dispatch/web build`.",
    );
  }
}

/** Asks the OS for a free port. `vite preview --strictPort` fails loudly if it gets taken. */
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
    options: { cwd: string; env: NodeJS.ProcessEnv },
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

  async stop(): Promise<void> {
    this.stopping = true;
    process.removeListener("exit", this.killOnExit);
    if (this.exited) return;
    const exited = once(this.child, "exit");
    this.child.kill("SIGTERM");
    const timer = setTimeout(() => {
      this.record(`no exit within ${SHUTDOWN_TIMEOUT_MS}ms, sending SIGKILL`);
      this.child.kill("SIGKILL");
    }, SHUTDOWN_TIMEOUT_MS);
    await exited;
    clearTimeout(timer);
    if (this.child.signalCode === "SIGKILL") {
      throw new Error(
        `${this.name} ignored SIGTERM and had to be killed:\n${this.output()}`,
      );
    }
  }

  private record(line: string): void {
    this.log.push(`[${this.name}] ${line}`);
    if (this.log.length > MAX_LOG_LINES) this.log.shift();
  }
}

/** Rejects when `proc` exits or the startup budget runs out before `ready` settles. */
async function whenReady<T>(
  proc: ManagedProcess,
  ready: Promise<T>,
): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      ready,
      once(proc.child, "exit").then(() => {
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

export async function launchStack(): Promise<Stack> {
  const binary = serverBinary();
  assertWebBuild();

  // The server must know the browser-facing origin up front: it is where the identity provider
  // sends the browser back to, and the only origin allowed to mutate with the session cookie.
  const port = await freePort();
  const webOrigin = `http://localhost:${port}`;

  // The server looks for agent CLIs to list their models and skills. It gets an empty home and a
  // PATH with one scripted CLI, so the ones installed on this machine are never started and cannot
  // change results.
  const sandbox = await mkdtemp(path.join(tmpdir(), "dispatch-e2e-home-"));

  let announce!: (readiness: Readiness) => void;
  const announced = new Promise<Readiness>((resolve) => (announce = resolve));
  const server = new ManagedProcess(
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
      env: { HOME: sandbox, PATH: FAKE_CLI_DIR, TMPDIR: tmpdir() },
    },
    // Readiness is a single JSON line on stdout; everything else goes to stderr.
    (line) => announce(JSON.parse(line) as Readiness),
  );

  let preview: ManagedProcess | undefined;
  try {
    const readiness = await whenReady(server, announced);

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
      },
      (line) => {
        if (line.includes(webOrigin)) listening();
      },
    );
    await whenReady(preview, previewReady);

    // Proves the whole chain: preview server, proxy, and the intended Dispatch server behind it.
    const health = await fetch(`${webOrigin}/healthz`);
    if (!health.ok) {
      throw new Error(`/healthz through the preview proxy: ${health.status}`);
    }

    const processes = [preview, server];
    return {
      webOrigin,
      appUrl: readiness.app_url,
      idpUrl: readiness.idp_url,
      control: new ControlClient(readiness.control_url),
      logs: () => [server, processes[0]!].map((p) => p.output()).join("\n"),
      assertAlive: () => processes.forEach((p) => p.assertAlive()),
      stop: async () => {
        // The proxy goes first: it holds the connections the server would wait for.
        for (const proc of processes) await proc.stop();
        await rm(sandbox, { recursive: true, force: true });
      },
    };
  } catch (error) {
    await preview?.stop();
    await server.stop();
    await rm(sandbox, { recursive: true, force: true });
    throw error;
  }
}
