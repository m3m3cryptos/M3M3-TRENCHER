# AI Explanation Layer V1

## Status

**Planned architectural component.**

This layer makes deterministic M3M3 evidence understandable to a human during manual wallet or token analysis.

It is not a replacement for canonical indicators, Risk Engine, Wallet Intelligence, Token Intelligence, CME, Holder Intelligence, Dev Reputation, Outcome Intelligence or Execution.

Its role is:

~~~text
CANONICAL FACTS
      │
      ▼
structured analysis contract
      │
      ▼
AI Explanation Layer
      │
      ▼
human-readable explanation
~~~

The AI explains evidence. It does not create evidence.

## 1. Manual use cases

The first supported subjects are:

~~~text
Explain Wallet
Explain Token
~~~

Examples:

- explain what kind of observable behavior a wallet has shown;
- explain why a wallet appears interesting or risky;
- explain whether observed performance is broad or based on a tiny sample;
- explain direct sells vs downstream transfers vs downstream sells;
- explain what happened after observed BUYs at 5m / 10m / 30m;
- explain holder concentration and holder-quality signals for a token;
- explain dev history and related-wallet evidence;
- explain CME / coordination evidence;
- explain why Risk Engine raised specific warnings;
- summarize contradictory evidence and uncertainty;
- translate technical metrics into plain human language.

The user may request a new explanation at any time from Web, Android, Telegram, CLI or another future client.

## 2. Explain on demand

AI explanation should be optional and user-triggered in manual mode.

Conceptual UI:

~~~text
WALLET 3Ycn...3RZm

Canonical facts
- BUYs: ...
- SELLs: ...
- outcomes: ...
- downstream activity: ...
- coverage: ...

[ Explain with AI ]
~~~

or:

~~~text
TOKEN 7xK3...pump

Market / holders / dev / wallets / CME / risk

[ Explain with AI ]
~~~

This avoids spending inference on every manual page load.

## 3. Human-readable output contract

The explanation should be structured before being rendered as prose.

Conceptual contract:

~~~text
AIExplanationReport
├── subject_type           WALLET | TOKEN
├── subject_identity
├── generated_at
├── model_provider
├── model_name
├── prompt_version
├── evidence_snapshot_id
├── summary
├── what_stands_out[]
├── positive_evidence[]
├── risk_evidence[]
├── uncertainty[]
├── missing_information[]
├── plain_language_explanation
└── evidence_refs[]
~~~

The explanation should answer what the facts mean, not merely repeat numbers.

## 4. Evidence-first rules

Mandatory rules:

1. The AI receives only canonical/structured facts available at analysis time.
2. Missing data remains missing and must never be silently converted to zero.
3. PENDING remains distinct from INSUFFICIENT.
4. Market outcome must never be described as wallet PnL.
5. Transfer must never be described as common ownership.
6. Ambiguous downstream attribution remains ambiguous.
7. Small sample size must be stated when it materially affects interpretation.
8. QUALITY, CONFIDENCE and COVERAGE remain separate concepts.
9. The AI may summarize or interpret deterministic risk flags but may not overwrite the Risk Engine result.
10. The AI must not invent motives, intentions, ownership or hidden relationships.
11. Every material claim should be traceable to one or more canonical evidence references.
12. Explanation must preserve no-lookahead rules.

## 5. Explanation, not hidden reasoning

M3M3 should expose a concise rationale and evidence-backed explanation.

It must not depend on storing or exposing private model chain-of-thought.

What is stored:

~~~text
facts used
evidence references
model/provider
prompt version
final explanation
structured reasons
uncertainty
timestamp
~~~

This is enough for reproducibility and audit without treating hidden model reasoning as canonical data.

## 6. Provider abstraction

The explanation layer must be provider-independent.

~~~text
AI Explanation Service
        │
   ┌────┼─────────────┐
   ▼    ▼             ▼
Ollama  BYOK API   Hosted provider
local   user key   optional future
~~~

Initial preference for personal deployment:

- local Ollama when available;
- optional external provider through a provider adapter;
- deterministic analysis remains usable even when AI is unavailable.

The core must not require AI for manual analysis.

## 7. Client independence

Clients request explanations through the API.

~~~text
Web / Android / Telegram / CLI
              │
              ▼
      ExplainAnalysisIntent
              │
              ▼
          M3M3 API
              │
              ▼
   AI Explanation Service
              │
              ▼
 canonical analysis snapshot
~~~

No client constructs its own AI prompt from raw databases.

This keeps prompt versioning, provider policy, security and evidence selection server-side.

## 8. Conversational follow-up

A future manual analysis page may allow evidence-grounded follow-up questions such as:

- Why do you consider the concentration risky?
- What evidence exists that this wallet sells through other wallets?
- How many trades support this conclusion?
- What would you need to see before confidence improves?

Follow-up answers must remain scoped to the same canonical analysis snapshot unless the user explicitly requests a refresh.

This prevents data from silently changing halfway through an explanation.

## 9. Suggested explanation modes

The same facts can be rendered at different levels without changing canonical truth:

~~~text
SIMPLE
plain language for quick human understanding

TECHNICAL
metrics, thresholds, coverage and provenance

FORENSIC
detailed evidence relationships, ambiguity and chronology
~~~

The default manual UI should favor SIMPLE with expandable evidence.

## 10. Auditability

For each explanation persist or log at minimum:

~~~text
explanation_id
subject identity
analysis snapshot identity/hash
generated_at
provider
model
prompt version
final structured explanation
evidence refs
~~~

The explanation is derived data and must never become canonical on-chain evidence.

## 11. Relationship to decisions

Manual explanation is informational.

~~~text
Canonical facts
      ├──► deterministic Risk / Signal logic
      │
      └──► AI Explanation
~~~

The explanation must not create a hidden shortcut:

~~~text
AI explanation -> direct execution   # forbidden
~~~

If a future agent uses an LLM as part of a decision system, that is a separate, versioned decision component behind the same deterministic preflight/risk boundary.

## 12. Implementation timing

Do not implement before the manual analysis contracts and API boundary are stable.

Preferred order:

~~~text
Wallet Performance Profile V1
        ↓
Core Boundary Hardening
        ↓
Manual Wallet / Token analysis contracts
        ↓
API V1
        ↓
AI Explanation Layer V1
        ↓
Web / Android presentation
~~~

The feature is architecturally reserved now so no client needs to be redesigned later.
