import React from "react";
import ReactDOM from "react-dom/client";
import { App } from "./App";
import "./styles/ide.css";

function disableAutoCapitalize(root: ParentNode) {
  root.querySelectorAll("input, textarea").forEach((el) => {
    if (el instanceof HTMLInputElement) {
      const t = el.type;
      if (t === "checkbox" || t === "radio" || t === "button" || t === "submit") {
        return;
      }
    }
    if (!el.hasAttribute("autocapitalize")) {
      el.setAttribute("autocapitalize", "none");
    }
    if (!el.hasAttribute("autocorrect")) {
      el.setAttribute("autocorrect", "off");
    }
    if (!el.hasAttribute("spellcheck")) {
      el.setAttribute("spellcheck", "false");
    }
  });
}

disableAutoCapitalize(document);
new MutationObserver((mutations) => {
  for (const m of mutations) {
    for (const node of m.addedNodes) {
      if (node instanceof Element) {
        if (node.matches("input, textarea")) {
          disableAutoCapitalize(node.parentNode ?? document);
        } else {
          disableAutoCapitalize(node);
        }
      }
    }
  }
}).observe(document.documentElement, { childList: true, subtree: true });

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>
);
