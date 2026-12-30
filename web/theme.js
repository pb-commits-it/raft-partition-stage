(() => {
  "use strict";
  try {
    const params = new URLSearchParams(window.location.search);
    const q = params.get("theme");
    let theme = "light";
    if (q === "dark" || q === "light") {
      theme = q;
    } else {
      const saved = window.localStorage.getItem("raft-stage-theme");
      if (saved === "dark" || saved === "light") {
        theme = saved;
      } else if (window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches) {
        theme = "dark";
      }
    }
    document.documentElement.setAttribute("data-theme", theme);
    if (params.get("still") === "1") {
      document.documentElement.setAttribute("data-still", "1");
    }
  } catch {
    document.documentElement.setAttribute("data-theme", "light");
  }
})();
