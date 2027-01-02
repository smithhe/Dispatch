import { expect, type Locator, type Page } from "@playwright/test";
import { AGENTS, escapeRegExp, type AgentKey } from "./chat.ts";

export class CommsPage {
  readonly rooms: Locator;
  readonly room: Locator;
  readonly newRoomDialog: Locator;
  readonly transcript: Locator;
  readonly composer: Locator;
  readonly approval: Locator;
  readonly attentionBanner: Locator;

  constructor(readonly page: Page) {
    this.rooms = page.getByRole("complementary", { name: "Agent rooms" });
    this.room = page.getByRole("region", { name: "Agent communication room" });
    this.newRoomDialog = page.getByRole("dialog", { name: "New Agent Room" });
    this.transcript = this.room.getByRole("log", {
      name: "Multi-agent transcript",
    });
    this.composer = this.room.getByRole("textbox", { name: "Room message" });
    this.approval = this.transcript.getByRole("region", {
      name: /^Approval request from /,
    });
    this.attentionBanner = this.room.getByRole("status", {
      name: "Room attention banner",
    });
  }

  async goto(roomId?: string): Promise<void> {
    await this.page.goto(
      roomId ? `/comms?room=${encodeURIComponent(roomId)}` : "/comms",
    );
    await expect(this.rooms).toBeVisible();
  }

  async createRoom(
    title: string,
    agents: AgentKey[],
    openingMessage?: string,
  ): Promise<void> {
    await this.rooms.getByRole("button", { name: "New Room" }).click();
    const dialog = this.newRoomDialog;
    await dialog.getByRole("textbox", { name: "Room Title" }).fill(title);
    for (const agent of agents) {
      await dialog
        .getByRole("checkbox", { name: new RegExp(`^${AGENTS[agent].name}`) })
        .check();
    }
    if (openingMessage !== undefined) {
      await dialog
        .getByRole("textbox", { name: "Opening Message (optional)" })
        .fill(openingMessage);
    }
    await dialog.getByRole("button", { name: "Create Room" }).click();
    await expect(dialog).toBeHidden();
    await this.expectOpen(title);
  }

  async expectOpen(title: string): Promise<void> {
    await expect(
      this.room.getByRole("heading", { level: 1, name: title, exact: true }),
    ).toBeVisible();
  }

  async openRoom(title: string): Promise<void> {
    await this.rooms.getByRole("button").filter({ hasText: title }).click();
    await this.expectOpen(title);
  }

  async post(text: string): Promise<void> {
    await this.composer.fill(text);
    // A trailing @mention opens the picker, which would otherwise take the Enter key.
    await this.button("Send").click();
    await expect(this.composer).toHaveValue("");
    await expect(this.message("You", text)).toBeVisible();
  }

  button(name: string): Locator {
    return this.room.getByRole("button", { name, exact: true });
  }

  /** Posted messages by `sender` whose whole body is `text`. */
  message(sender: string, text: string): Locator {
    return this.transcript
      .getByRole("article")
      .filter({
        has: this.page.getByRole("strong").filter({
          hasText: new RegExp(`^${escapeRegExp(sender)}$`),
        }),
      })
      .filter({
        has: this.page.getByRole("paragraph").filter({
          hasText: new RegExp(`^${escapeRegExp(text)}$`),
        }),
      });
  }

  /** The bubble of a turn that is still streaming. */
  live(agent: AgentKey): Locator {
    return this.transcript.getByRole("article", {
      name: `Live response from ${AGENTS[agent].name}`,
    });
  }
}
