import { expect, type Locator, type Page } from "@playwright/test";

export class InboxPage {
  readonly queue: Locator;
  readonly notice: Locator;

  constructor(readonly page: Page) {
    this.queue = page.getByRole("listbox", { name: "Decision cards queue" });
    this.notice = page
      .getByRole("status")
      .filter({ hasText: /Decision recorded|Follow-up question recorded/ });
  }

  async goto(cardId?: string): Promise<void> {
    await this.page.goto(
      cardId ? `/inbox?card=${encodeURIComponent(cardId)}` : "/inbox",
    );
    await expect(
      this.page.getByRole("heading", { level: 1, name: "Decision Inbox" }),
    ).toBeVisible();
  }

  tab(name: "Pending" | "Resolved" | "All"): Locator {
    return this.page
      .getByRole("tablist", { name: "Inbox status" })
      .getByRole("tab", { name: new RegExp(`^${name}`) });
  }

  async expectCounts(pending: number, resolved: number): Promise<void> {
    await expect(this.tab("Pending")).toHaveText(`Pending (${pending})`);
    await expect(this.tab("Resolved")).toHaveText(`Resolved (${resolved})`);
  }

  queueItem(title: string): Locator {
    return this.queue.getByRole("option").filter({ hasText: title });
  }

  card(title: string): Locator {
    return this.page.getByRole("region", {
      name: `Decision Card: ${title}`,
      exact: true,
    });
  }

  async select(title: string): Promise<Locator> {
    await this.queueItem(title).click();
    const card = this.card(title);
    await expect(card).toBeVisible();
    return card;
  }

  async accept(title: string, note?: string): Promise<void> {
    const card = this.card(title);
    if (note !== undefined) {
      await card.getByRole("button", { name: "Add a note" }).click();
      await card.getByRole("textbox", { name: "Note (optional)" }).fill(note);
    }
    await card.getByRole("button", { name: "Accept", exact: true }).click();
  }

  async chooseAlternative(title: string, option: string): Promise<void> {
    const card = this.card(title);
    await card.getByRole("button", { name: "Choose alternative" }).click();
    await card.getByRole("radio", { name: option, exact: true }).check();
    await card.getByRole("button", { name: "Submit alternative" }).click();
  }

  async requestChanges(title: string, note: string): Promise<void> {
    const card = this.card(title);
    await card.getByRole("button", { name: "Request changes" }).click();
    await card
      .getByRole("textbox", { name: "What should change?" })
      .fill(note);
    await card.getByRole("button", { name: "Send change request" }).click();
  }

  async askQuestion(title: string, question: string): Promise<void> {
    const card = this.card(title);
    await card.getByRole("button", { name: "Ask a question" }).click();
    await card
      .getByRole("textbox", { name: "What do you want to know?" })
      .fill(question);
    await card.getByRole("button", { name: "Send question" }).click();
  }

  /** The buttons that decide a pending card. A resolved card must show none of them. */
  decisionButtons(title: string): Locator {
    return this.card(title).getByRole("button", {
      name: /^(Accept|Choose alternative|Request changes|Ask a question|Add a note)$/,
    });
  }
}
