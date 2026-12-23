const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { test } = require("node:test");
const vm = require("node:vm");
const { join } = require("node:path");

test("pilot views escape API strings and encode the admission filter", async () => {
  const app = readFileSync(join(__dirname, "../../src/m3m3/dashboard/static/app.js"), "utf8");
  const escapeValue = (label) => `<${label} data-x="'&">`;
  const fields = (labels) => Object.fromEntries(labels.map((label) => [label, escapeValue(label)]));
  const nodes = new Map();
  const requests = [];
  const responses = {
    admissions: {
      status: "AVAILABLE",
      admissions: [fields(["venue", "market_state", "fdv_basis", "fdv_supply_observed_at_utc"])],
    },
    "candidate-register": {
      chains: {
        [escapeValue("chain")]: { unique_tokens: {
          admitted_by_state: { [escapeValue("admissionState")]: 1 },
          discarded_by_primary_reason: { [escapeValue("primaryReason")]: 1 },
        } },
      },
    },
    "outcome-reference": {
      horizons: { 300: { [escapeValue("cohort")]: { missing_by_cause: { [escapeValue("missingCause")]: 1 } } } },
      discard_sample: { strata: [
        fields(["market_state", "age_band", "fdv_band", "reason_class", "inclusion_probability", "inverse_probability_weight"]),
      ] },
    },
  };
  const context = vm.createContext({
    URLSearchParams, selectedRun: "test", loadSequence: 1,
    document: { querySelector(selector) {
      if (!nodes.has(selector)) nodes.set(selector, { classList: { toggle() {} }, addEventListener() {} });
      return nodes.get(selector);
    } },
    runPath: (path) => path,
    api: async (path) => {
      requests.push(path);
      return responses[path.split("/").at(-1).split("?")[0]];
    },
    status: {
      campaign_lifecycle: {},
      solana_admissions: {
        status: "AVAILABLE",
        average_unique_tokens_per_full_hour: escapeValue("average"),
        hours: [fields(["start_utc", "end_utc"])],
      },
    },
  });
  vm.runInContext(app.slice(0, app.indexOf("const compactMoney")), context);
  vm.runInContext(app.slice(app.indexOf("const admissionPageSize"), app.indexOf("function heatBand")), context);
  nodes.get("#admissions-state").value = escapeValue("filter");
  await vm.runInContext("renderCampaignEvidence(status, selectedRun, loadSequence)", context);

  const query = new URL(requests.find((path) => path.includes("/admissions?")), "http://localhost").searchParams;
  assert.equal(query.get("state"), escapeValue("filter"));
  const checkEscaped = (id, labels) => {
    const markup = nodes.get(id).innerHTML;
    for (const label of labels) {
      assert.ok(markup.includes(`&lt;${label} data-x=&quot;&#39;&amp;&quot;&gt;`), label);
      assert.ok(!markup.includes(escapeValue(label)), label);
    }
  };
  checkEscaped("#campaign-admissions", ["venue", "market_state", "fdv_basis", "fdv_supply_observed_at_utc"]);
  checkEscaped("#campaign-register", ["chain", "admissionState", "primaryReason"]);
  checkEscaped("#campaign-reference", ["cohort", "missingCause", "market_state", "age_band", "fdv_band", "reason_class",
    "inclusion_probability", "inverse_probability_weight"]);
  checkEscaped("#campaign-solana-admissions", ["average", "start_utc", "end_utc"]);
});
