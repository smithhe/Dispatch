import { expect, type Locator, type Page } from "@playwright/test";

export type Stage =
  | "Backlog"
  | "Ready"
  | "Blocked"
  | "In Progress"
  | "In Review"
  | "Done";

export interface Blocker {
  reason: string;
  owner: string;
  nextAction: string;
}

export class BoardPage {
  readonly textFilter: Locator;
  readonly blockDialog: Locator;
  readonly completeDialog: Locator;

  constructor(readonly page: Page) {
    this.textFilter = page.getByRole("searchbox", { name: "Filter board text" });
    this.blockDialog = page.getByRole("dialog", { name: /^Move to Blocked/ });
    this.completeDialog = page.getByRole("dialog", { name: /^Complete Ticket/ });
  }

  async goto(search = ""): Promise<void> {
    await this.page.goto(`/board${search}`);
    await expect(
      this.page.getByRole("heading", { level: 1, name: "Board" }),
    ).toBeVisible();
  }

  column(stage: Stage): Locator {
    return this.page.getByRole("region", {
      name: `${stage} column`,
      exact: true,
    });
  }

  card(title: string): Locator {
    return this.page.getByRole("article", {
      name: `Ticket ${title}`,
      exact: true,
    });
  }

  /** Every card currently on the board. */
  get cards(): Locator {
    return this.page.getByRole("article", { name: /^Ticket / });
  }

  stageSelect(title: string): Locator {
    return this.page.getByRole("combobox", {
      name: `Move stage for ${title}`,
      exact: true,
    });
  }

  filter(name: "product" | "project" | "stage" | "agent" | "ticket kind") {
    return this.page.getByRole("combobox", { name: `Filter by ${name}` });
  }

  async openTicket(title: string): Promise<void> {
    await this.card(title).getByRole("button", { name: title }).click();
  }

  async move(title: string, stage: Stage): Promise<void> {
    await this.stageSelect(title).selectOption({ label: stage });
  }

  async drag(title: string, stage: Stage): Promise<void> {
    await this.card(title).dragTo(this.column(stage));
  }

  async expectInColumn(title: string, stage: Stage): Promise<void> {
    await expect(
      this.column(stage).getByRole("article", {
        name: `Ticket ${title}`,
        exact: true,
      }),
    ).toBeVisible();
    // Exactly one card board-wide: a move must not leave a copy behind.
    await expect(this.card(title)).toHaveCount(1);
  }

  async fillBlocker(blocker: Partial<Blocker>): Promise<void> {
    const dialog = this.blockDialog;
    if (blocker.reason !== undefined) {
      await dialog.getByLabel("Blocker Reason").fill(blocker.reason);
    }
    if (blocker.owner !== undefined) {
      await dialog.getByLabel("Blocker Owner").fill(blocker.owner);
    }
    if (blocker.nextAction !== undefined) {
      await dialog.getByLabel("Next Action").fill(blocker.nextAction);
    }
  }

  async confirmBlock(): Promise<void> {
    await this.blockDialog
      .getByRole("button", { name: "Confirm Blocked" })
      .click();
  }
}
