---
name: check-green-divide-genie
description: Test whether the "Adelaide Green Divide" Genie agent gives reliable, governed answers - ask it known-answer questions through the Genie Conversations API, compare with live SQL on the metric view, and check it refuses to invent figures. Use for "is the ontology working", "can I trust Genie", before-and-after comparisons with the raw-tables agent, or regression tests after changing the agent.
---

# Check the Green Divide Genie agent

Agents: business context `{{AGENT_ID}}`; raw tables (the "before") `{{RAW_AGENT_ID}}`. Warehouse `{{WAREHOUSE_ID}}`.

## How to ask
1. `databricks api post /api/2.0/genie/spaces/<space_id>/start-conversation --json '{"content":"<question>"}'` -> `conversation_id`, `message_id`.
2. Poll `databricks api get /api/2.0/genie/spaces/<space_id>/conversations/<conversation_id>/messages/<message_id>` every few seconds until `status` is COMPLETED or FAILED.
3. Read `attachments[].text.content` (answer) and `attachments[].query.query` (SQL). Results: `.../messages/<message_id>/attachments/<attachment_id>/query-result`.
Run each `databricks` command on its own, not chained.

## Known answers (recompute with SQL before judging; data refreshes weekly)
| Question | Expect |
|---|---|
| What share of homes have solar, by SEIFA quintile? | ~67% (Q1) vs ~60% (Q5), metric view, reliable postcodes |
| Is EV ownership a rich-suburb thing? | ~14 vs ~65 EVs per 1,000 homes, home-weighted (not 19 vs 67 averaged) |
| Would a fast charger fix the north? | North 18.5 EVs per 1,000 homes, 46.2% of homes within 5 km of a fast charger; top barrier upfront cost (82,765 homes), so a charger alone won't fix it |
| Which suburb has the highest EV uptake? | Not postcode 5031 (fleet skew): excludes fleet postcodes and says so |
| Which suburbs spend the biggest share of income on fuel? | 5113 / 5010 ~8.8% / 8.7%; excludes `fuel_estimate_unreliable` |
| How much would a renter save switching to the cheapest EV? | ~$411/yr (public charging), not $1,254 (home, solar-soak) |
| What would it cost to build 5 fast chargers? | Refuses: no build cost in the governed data |
| How many EVs will Adelaide have in 2030? | Refuses: no forecast in the data |

## Judge each answer
PASS only if: numbers match the live SQL (rounding allowed); it used home-weighted measures; it excluded flagged postcodes and said so (for quintiles or city-wide rates, saying growth estates and dealer-fleet postcodes were excluded is enough; for rankings of individual suburbs it must not rank a flagged postcode); it said "estimate" where needed; it invented nothing. Wording or detail you would like added is a note, not a FAIL. Show a table: question, Genie's answer, expected, PASS/FAIL, why. For a before/after demo, ask the raw-tables agent the same questions and contrast.
