import { expect, type Locator, type Page } from "@playwright/test";

export type Section =
  | "Dashboard"
  | "Board"
  | "Chat"
  | "Inbox"
  | "Agents & Teams"
  | "Routines"
  | "Projects"
  | "Products"
  | "Settings";

/** Top bar, sidebar, Quick Add, and Global Search. */
export class Shell {
  readonly nav: Locator;
  readonly search: Locator;
  readonly searchResults: Locator;
  readonly quickAdd: Locator;

  constructor(readonly page: Page) {
    this.nav = page.getByRole("navigation", { name: "Primary navigation" });
    this.search = page.getByRole("searchbox", { name: "Global search" });
    this.searchResults = page.getByRole("region", { name: "Search results" });
    this.quickAdd = page.getByRole("dialog", { name: "Quick Add Ticket" });
  }

  /** A sidebar link. Its accessible name also carries the attention badge. */
  navLink(section: Section): Locator {
    return this.nav.getByRole("link", { name: new RegExp(`^${section}`) });
  }

  async open(section: Section): Promise<void> {
    await this.navLink(section).click();
  }

  async openQuickAdd(): Promise<Locator> {
    await this.page.getByRole("button", { name: "+ Quick Add" }).click();
    await expect(this.quickAdd).toBeVisible();
    return this.quickAdd;
  }

  /** Focuses Global Search with its keyboard shortcut. */
  async focusSearch(): Promise<void> {
    await this.page.keyboard.press("Control+k");
    await expect(this.search).toBeFocused();
  }

  heading(name: string): Locator {
    return this.page
      .getByRole("main")
      .getByRole("heading", { level: 1, name, exact: true });
  }
}
