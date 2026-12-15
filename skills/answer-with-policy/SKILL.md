---
name: answer-with-policy
description: Answer Adelaide EV, solar and battery questions by combining governed numbers (Adelaide Green Divide Genie agent / gold tables) with official policy documents in Google Drive (folder "{{POLICY_FOLDER}}"). Use for "which policies address this barrier", "does program X help renters", "who benefits from the EV discount", or any question that mixes suburb data with policy.
---

# Answer with data + policy

## 1. Get the numbers (governed)
Ask the "Adelaide Green Divide" Genie agent (`{{AGENT_ID}}`) or query `{{CATALOG}}.{{GOLD}}.suburb_profile` / metric view `{{GOLD}}.suburb_metrics`. Typical facts: a suburb's `primary_barrier` and barrier flags, `pct_renters`, `median_income`, EVs and batteries per 1,000 homes, renter vs homeowner cost in `{{GOLD}}.vehicle_cost_comparison`.

## 2. Get the policy (documents)
Search Google Drive in the folder "{{POLICY_FOLDER}}". Start with the Google Doc "INDEX - EV and Solar Policy Documents" (verified facts with page numbers), then open the PDF to quote it. Documents:
- National Electric Vehicle Strategy (DCCEEW, 2023): renters and apartments charging, p. 24
- Electric Car Discount review, final report (Treasury, 2026): higher earners benefit more; salary packaging only, p. 5
- Cheaper Home Batteries Program + eligibility (DCCEEW): ~30% discount applied by the installer; 5-100 kWh
- Solar Sharer Offer fact sheet (AER, 2026): free noon-3pm, smart meter, no panels needed, opt-in
- Default Market Offer 2026-27 (AER): SA tariffs
- EV charger for strata residents (energy.gov.au): tenant needs landlord approval
- SA Dept for Energy and Mining EV page: SA EV subsidy ended 1 Jan 2024; strata approval required
- SA statewide charging network (DEM): $12.35M to RAA, 550+ chargers, 140+ stations

## 3. Combine
Answer in this shape:
1. What the data shows (number, table, data date).
2. What policy says (document, page, short quote).
3. The fit or the gap (e.g. the barrier is upfront cost, but the main upfront-cost policy favours salary-packaged higher earners).
4. What isn't known from either source.

## Rules
- Quote only what the documents say; give document name and the page shown in the INDEX. If the INDEX gives no page for a quote, don't give one.
- Never paraphrase a policy into a stronger claim, and include the document's own counterpoints (e.g. the EV discount review also finds high take-up in outer suburbs, pp. 5, 35).
- Never add facts about people that aren't in the data or the documents: no claims about occupations, employers, sectors, attitudes or what residents can afford.
- Don't say a program "doesn't exist yet" or "hasn't been delivered" unless a document says so; say "the documents in this folder don't describe a program for X".
- Numbers come only from the governed data, never from memory or the web.
- If Drive isn't connected or a document isn't found, say so instead of answering from general knowledge.
