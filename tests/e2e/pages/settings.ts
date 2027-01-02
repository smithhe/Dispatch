import { expect, type Locator, type Page } from "@playwright/test";

export type SettingsTabName =
  | "General"
  | "Hosts"
  | "Models"
  | "Linear Sync"
  | "System & Auth";

export class SettingsPage {
  constructor(readonly page: Page) {}

  async goto(tab?: string): Promise<void> {
    await this.page.goto(tab ? `/settings?tab=${tab}` : "/settings");
    await expect(
      this.page.getByRole("heading", { level: 1, name: "Settings" }),
    ).toBeVisible();
  }

  tab(name: SettingsTabName): Locator {
    return this.page
      .getByRole("tablist", { name: "Settings sections" })
      .getByRole("tab", { name: new RegExp(`^${name}`) });
  }

  panel(name: string): Locator {
    return this.page.getByRole("tabpanel", { name, exact: true });
  }

  theme(name: "Dark" | "Light"): Locator {
    return this.page
      .getByRole("group", { name: "Theme" })
      .getByRole("button", { name, exact: true });
  }
}
