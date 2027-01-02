import { expect, type Locator, type Page } from "@playwright/test";

/** The ticket detail pane that opens over the board. */
export class TicketPane {
  readonly pane: Locator;
  readonly title: Locator;
  readonly description: Locator;
  readonly stage: Locator;
  readonly assignee: Locator;

  constructor(readonly page: Page) {
    this.pane = page.getByRole("complementary", { name: "Ticket detail pane" });
    this.title = this.pane.getByRole("textbox", { name: "Title", exact: true });
    this.description = this.pane.getByRole("textbox", {
      name: "Description",
      exact: true,
    });
    this.stage = this.pane.getByRole("combobox", { name: "Stage", exact: true });
    this.assignee = this.pane.getByRole("combobox", { name: "Assigned Agent" });
  }

  async goto(ticketId: string): Promise<void> {
    await this.page.goto(`/board?ticket=${encodeURIComponent(ticketId)}`);
    await expect(this.title).toBeVisible();
  }

  async save(): Promise<void> {
    await this.pane.getByRole("button", { name: "Save Changes" }).click();
    await expect(this.pane.getByText("Saved changes.")).toBeVisible();
  }

  async close(): Promise<void> {
    await this.pane.getByRole("button", { name: "Close", exact: true }).click();
    await expect(this.pane).toBeHidden();
  }

  async openTab(
    name: "Overview" | "Runs" | "PR Reviews" | "Questions" | "Sub-tickets",
  ): Promise<void> {
    await this.pane.getByRole("tab", { name: new RegExp(`^${name}`) }).click();
  }

  answerOptions(question: string): Locator {
    return this.pane.getByRole("radiogroup", {
      name: `Answer options for ${question}`,
    });
  }

  async answerWithOption(question: string, option: string): Promise<void> {
    await this.answerOptions(question)
      .getByRole("radio", { name: option, exact: true })
      .click();
    await this.pane.getByRole("button", { name: "Submit Answer" }).click();
  }

  async answerWithText(question: string, answer: string): Promise<void> {
    await this.answerOptions(question)
      .getByRole("radio", { name: "Custom answer..." })
      .click();
    await this.pane
      .getByRole("textbox", { name: `Custom answer for ${question}` })
      .fill(answer);
    await this.pane.getByRole("button", { name: "Submit Answer" }).click();
  }
}
