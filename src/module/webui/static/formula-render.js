(() => {
  "use strict";

  if (typeof window.katex?.render !== "function") {
    return;
  }

  document.querySelectorAll(".math-block[data-latex]").forEach((element) => {
    const formula = element.dataset.latex;
    if (!formula) return;
    const sections = formula.split(/\\(?:quad|qquad)\s+/);
    const displayFormula = sections.length > 1
      ? `\\begin{gathered}${sections.join(" \\\\ ")}\\end{gathered}`
      : formula;
    try {
      window.katex.render(displayFormula, element, {
        displayMode: true,
        throwOnError: false,
        strict: "warn",
        trust: false,
        output: "htmlAndMathml",
      });
    } catch (error) {
      element.textContent = formula;
      element.classList.add("math-error");
      element.title = error instanceof Error ? error.message : String(error);
    }
  });

  if (typeof window.renderMathInElement !== "function") {
    return;
  }
  document
    .querySelectorAll(
      ".feature-meaning, .detail-meaning, .calculator-meaning, .formula-note, .formula-caveat",
    )
    .forEach((element) => {
      window.renderMathInElement(element, {
        delimiters: [
          {left: "$$", right: "$$", display: false},
          {left: "$", right: "$", display: false},
          {left: "\\(", right: "\\)", display: false},
        ],
        throwOnError: false,
        strict: "warn",
        trust: false,
        ignoredTags: ["script", "noscript", "style", "textarea", "pre", "code"],
      });
    });
})();
