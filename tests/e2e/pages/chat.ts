import { expect, type Locator, type Page } from "@playwright/test";

/** Seeded agents, by the names and ids the baseline workspace gives them. */
export const AGENTS = {
  codex: { id: "agent_codex", name: "Codex Builder" },
  antigravity: { id: "agent_antigravity", name: "Antigravity Reviewer" },
  cursor: { id: "agent_cursor", name: "Cursor Specialist" },
} as const;

export type AgentKey = keyof typeof AGENTS;

export interface NewChat {
  agent: AgentKey;
  title: string;
  /** Defaults to a workspace-scoped chat. */
  scope?:
    | { kind: "product"; label: string }
    | { kind: "project"; label: string }
    | { kind: "ticket"; label: string };
  pinned?: boolean;
}

const SCOPE_LABELS = {
  product: "Product",
  project: "Project",
  ticket: "Ticket",
} as const;

export class ChatPage {
  readonly hub: Locator;
  readonly panel: Locator;
  readonly newChatDialog: Locator;
  readonly transcript: Locator;
  readonly composer: Locator;
  readonly approval: Locator;
  readonly alert: Locator;

  constructor(readonly page: Page) {
    this.hub = page.getByRole("complementary", { name: "Chat threads hub" });
    this.panel = page.getByRole("region", { name: "Chat thread panel" });
    this.newChatDialog = page.getByRole("dialog", {
      name: "New Agent Chat Thread",
    });
    this.transcript = this.panel.getByRole("log", { name: /^Transcript for / });
    this.composer = this.panel.getByRole("textbox", { name: /^Message / });
    this.approval = this.transcript.getByRole("region", {
      name: /^Approval request: /,
    });
    this.alert = this.panel.getByRole("alert");
  }

  async goto(): Promise<void> {
    await this.page.goto("/chat");
    await expect(this.hub).toBeVisible();
  }

  async start(chat: NewChat): Promise<void> {
    await this.goto();
    await this.hub.getByRole("button", { name: "New Chat" }).click();
    const dialog = this.newChatDialog;
    await dialog
      .getByRole("combobox", { name: "Agent", exact: true })
      .selectOption(AGENTS[chat.agent].id);
    if (chat.scope) {
      const label = SCOPE_LABELS[chat.scope.kind];
      await dialog.getByRole("combobox", { name: "Scope" }).selectOption(label);
      await dialog
        .getByRole("combobox", { name: label, exact: true })
        .selectOption({ label: chat.scope.label });
    }
    await dialog.getByLabel("Title (optional)").fill(chat.title);
    if (chat.pinned) {
      await dialog.getByRole("checkbox", { name: "Pin this thread" }).check();
    }
    await dialog.getByRole("button", { name: "Start Chat" }).click();
    await expect(dialog).toBeHidden();
    await this.expectOpen(chat.title);
  }

  async expectOpen(title: string): Promise<void> {
    await expect(
      this.panel.getByRole("heading", { name: title, exact: true }),
    ).toBeVisible();
    await expect(this.composer).toBeVisible();
  }

  /** Reloads and waits until the same conversation is back on screen. */
  async reload(): Promise<void> {
    const owner = await this.ownerMessages.count();
    const agent = await this.agentMessages.count();
    await this.page.reload();
    await expect(this.ownerMessages).toHaveCount(owner);
    await expect(this.agentMessages).toHaveCount(agent);
  }

  /** Sends, or queues while a turn is running, and waits for it to enter the transcript. */
  async send(text: string): Promise<void> {
    const before = await this.ownerMessages.count();
    await this.composer.fill(text);
    await this.button(/^(Send|Queue)$/).click();
    await expect(this.composer).toHaveValue("");
    await expect(this.ownerMessages).toHaveCount(before + 1);
    await expect(this.ownerMessages.last()).toContainText(text);
  }

  button(name: string | RegExp): Locator {
    return this.panel.getByRole("button", { name, exact: true });
  }

  get ownerMessages(): Locator {
    return this.transcript.getByRole("article", { name: "You message" });
  }

  /** Every agent bubble, whether still streaming or already persisted. */
  get agentMessages(): Locator {
    return this.transcript.getByRole("article", {
      name: /^(?!You |System ).* message$/,
    });
  }

  /** The card of a question the agent asked with this title. */
  question(title: string): Locator {
    return this.transcript.getByRole("region", { name: title, exact: true });
  }

  get lastReply(): Locator {
    return this.agentMessages.last();
  }

  /** Agent messages whose whole body is `text`. */
  replyText(text: string): Locator {
    return this.agentMessages.getByText(text, { exact: true });
  }

  /** No turn is running or queued any more. */
  async expectIdle(): Promise<void> {
    await expect(this.button("Stop")).toBeHidden();
    await expect(this.button("Send")).toBeVisible();
  }

  /** The button that opens a thread. Its name also carries the agent, status, and age. */
  thread(title: string): Locator {
    return this.hub.getByRole("button", {
      name: new RegExp(`^(?!Thread actions for ).*${escapeRegExp(title)}`),
    });
  }

  threadGroup(name: "Pinned" | "Active"): Locator {
    return this.hub.getByRole("region", { name, exact: true });
  }

  /** The collapsed footer that keeps archived threads out of the way. */
  get archived(): Locator {
    return this.hub.getByLabel("Archived threads", { exact: true });
  }

  /** Thread titles in `within`, by the one control every row has. */
  rows(within: Locator = this.hub): Locator {
    return within.getByRole("button", { name: /^Thread actions for / });
  }

  row(title: string, within: Locator = this.hub): Locator {
    return within.getByRole("button", {
      name: `Thread actions for ${title}`,
      exact: true,
    });
  }

  async openFilters(): Promise<Locator> {
    await this.hub.getByRole("button", { name: /^Filter threads/ }).click();
    const dialog = this.page.getByRole("dialog", { name: "Thread filters" });
    await expect(dialog).toBeVisible();
    return dialog;
  }

  async threadAction(title: string, action: string): Promise<void> {
    await this.hub
      .getByRole("button", { name: `Thread actions for ${title}`, exact: true })
      .click();
    await this.page
      .getByRole("menu", { name: `Actions for ${title}` })
      .getByRole("menuitem", { name: action, exact: true })
      .click();
  }
}

export function escapeRegExp(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}
