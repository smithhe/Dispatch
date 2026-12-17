import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import "./styles/tokens.css";
import "./styles/app.css";
import { App } from "./App";
import {
  applyWorkspaceTheme,
  readWorkspacePreferences,
} from "./lib/preferences";

applyWorkspaceTheme(readWorkspacePreferences().theme);

const rootElement = document.getElementById("root");
if (!rootElement) {
  throw new Error("Root container #root not found");
}

createRoot(rootElement).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
