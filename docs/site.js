"use strict";

const themeButton = document.querySelector("#theme-toggle");
const systemTheme = window.matchMedia("(prefers-color-scheme: light)");
const themeKey = "korral-docs-theme";
const statusMessage = document.querySelector("#status");
let selectedTheme = null;
let statusTimeout;
const themedDemos = [...document.querySelectorAll("img[data-light-src]")].map((image) => {
  const poster = image.closest("picture").querySelector('source[media="(prefers-reduced-motion: reduce)"]');
  return {
    image,
    poster,
    darkSource: image.getAttribute("src"),
    darkPoster: poster.getAttribute("srcset"),
  };
});

function notify(message) {
  clearTimeout(statusTimeout);
  statusMessage.textContent = message;
  statusTimeout = setTimeout(() => { statusMessage.textContent = ""; }, 4500);
}

try {
  const saved = localStorage.getItem(themeKey);
  if (saved === "dark" || saved === "light") selectedTheme = saved;
  else if (saved !== null) console.warn("Ignoring an unrecognized documentation theme.");
} catch (error) {
  console.warn("The browser does not allow reading the documentation theme preference.", error);
}

function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  const light = theme === "light";
  const label = `Switch to ${light ? "dark" : "light"} mode`;
  themeButton.setAttribute("aria-label", label);
  themeButton.title = label;
  for (const demo of themedDemos) {
    const source = light ? demo.image.dataset.lightSrc : demo.darkSource;
    const poster = light ? demo.poster.dataset.lightSrcset : demo.darkPoster;
    if (demo.poster.getAttribute("srcset") !== poster) demo.poster.setAttribute("srcset", poster);
    if (demo.image.getAttribute("src") !== source) demo.image.setAttribute("src", source);
  }
}

applyTheme(selectedTheme || (systemTheme.matches ? "light" : "dark"));
themeButton.hidden = false;
themeButton.addEventListener("click", () => {
  selectedTheme = document.documentElement.dataset.theme === "light" ? "dark" : "light";
  applyTheme(selectedTheme);
  try {
    localStorage.setItem(themeKey, selectedTheme);
  } catch (error) {
    console.warn("The browser does not allow saving the documentation theme preference.", error);
    notify("Theme changed. This browser could not save your preference.");
  }
});
systemTheme.addEventListener("change", (event) => {
  if (selectedTheme === null) applyTheme(event.matches ? "light" : "dark");
});

for (const button of document.querySelectorAll("[data-copy]")) {
  button.hidden = false;
  button.addEventListener("click", async () => {
    const code = document.getElementById(button.dataset.copy);
    try {
      await navigator.clipboard.writeText(code.textContent.trim());
      notify("Copied to clipboard.");
    } catch (error) {
      console.warn("The browser could not copy the command.", error);
      notify("Copy was blocked. Select the command and copy it manually.");
    }
  });
}
