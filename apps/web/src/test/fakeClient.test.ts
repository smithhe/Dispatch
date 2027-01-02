import { render } from "@testing-library/react";
import { createElement, useEffect } from "react";
import { describe, expect, it } from "vitest";
import { createApiClient } from "../api/client";
import {
  assertNoUnstubbedCalls,
  createFakeClient,
  createFakeWorkspace,
  ORG_ID,
  takeUnstubbedCalls,
} from "./fakeClient";

describe("createFakeClient", () => {
  it("has every method of the real client", () => {
    expect(Object.keys(createFakeClient()).sort()).toEqual(
      Object.keys(createApiClient({ fetchImpl: fetch })).sort(),
    );
  });

  it("throws from a method without a stub, naming it", () => {
    const client = createFakeClient();

    expect(() => client.listProducts()).toThrow(
      "Unstubbed ApiClient method: listProducts",
    );
    // Forgotten here, or the check after each test would fail this one.
    expect(takeUnstubbedCalls()).toEqual(["listProducts"]);
  });

  it("catches a call made while the page unmounts", () => {
    const client = createFakeClient();
    const Page = () => {
      useEffect(
        () => () => {
          // Swallowed, as React Query swallows what a query throws.
          try {
            void client.listProducts();
          } catch {}
        },
        [],
      );
      return null;
    };
    render(createElement(Page));

    expect(assertNoUnstubbedCalls).toThrow(
      "Unstubbed ApiClient method: listProducts",
    );
  });

  it("answers from a stub", async () => {
    const client = createFakeClient({
      listProducts: async () => ({ org_id: ORG_ID, products: [] }),
    });

    await expect(client.listProducts()).resolves.toEqual({
      org_id: ORG_ID,
      products: [],
    });
    expect(takeUnstubbedCalls()).toEqual([]);
  });
});

describe("createFakeWorkspace", () => {
  it("leaves every write without a stub", () => {
    const { client } = createFakeWorkspace();

    expect(() => client.updateTicket("tkt_export", {})).toThrow(
      "Unstubbed ApiClient method: updateTicket",
    );
    expect(takeUnstubbedCalls()).toEqual(["updateTicket"]);
  });
});
