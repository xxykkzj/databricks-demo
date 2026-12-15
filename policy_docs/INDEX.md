# Policy documents

Nine official public documents used by the Decision Room tab (`06_policy_docs` checks each vetted quote word for word
against the document text) and, optionally, by Genie One through the Google Drive connector.

**They are not in this repo.** Copyright stays with each publisher. The setup job (or `scripts/fetch_sources.py`)
downloads them from the links below into `/Volumes/<catalog>/<prefix>bronze/raw_sources/policy_docs/`.

| File name (without extension) | Publisher | Format | Official link |
|---|---|---|---|
| `2023_National_Electric_Vehicle_Strategy_DCCEEW` | Australian Government (DCCEEW), April 2023 | PDF | https://www.dcceew.gov.au/sites/default/files/documents/national-electric-vehicle-strategy.pdf |
| `2026_Electric_Car_Discount_Review_Final_Report_Treasury` | Treasury and DCCEEW, statutory review final report, 2026 | PDF | https://treasury.gov.au/sites/default/files/2026-06/p2026-766052-final-report-edc-review.pdf |
| `2026_Cheaper_Home_Batteries_Program_DCCEEW` | DCCEEW program page | web page | https://www.dcceew.gov.au/energy/programs/cheaper-home-batteries |
| `2026_Cheaper_Home_Batteries_Eligibility_DCCEEW` | DCCEEW eligibility page | web page | https://www.dcceew.gov.au/energy/programs/cheaper-home-batteries/eligibility-information |
| `2026_Solar_Sharer_Offer_Fact_Sheet_AER` | Australian Energy Regulator, May 2026 | PDF | https://www.aer.gov.au/system/files/2026-05/AER%20-%20Solar%20Sharer%20Offer%20fact%20sheet%20-%20DMO%208%20final%20determination.pdf |
| `2026_Default_Market_Offer_2026-27_Final_Determination_AER` | Australian Energy Regulator, 26 May 2026 | PDF | https://www.aer.gov.au/system/files/2026-05/AER%20-%20Final%20determination%20-%20Default%20market%20offer%202026%E2%80%9327.pdf |
| `2025_EV_Charger_for_Strata_Residents_energy_gov_au` | Australian Government (energy.gov.au), 2025 | web page | https://www.energy.gov.au/electric-vehicles/owning-electric-vehicle/charging-options-houses-and-strata/installing-personal-ev-charger-strata-building-residents |
| `2026_SA_Electric_Vehicles_Policy_FAQ_DEM` | Government of SA, Department for Energy and Mining | web page (blocks scripts: save as PDF) | https://energymining.sa.gov.au/industry/hydrogen-and-renewable-energy/electric-vehicles |
| `2026_SA_Statewide_EV_Charging_Network_DEM` | Government of SA, Department for Energy and Mining | web page (blocks scripts: save as PDF) | https://energymining.sa.gov.au/industry/hydrogen-and-renewable-energy/electric-vehicles/statewide-EV-charging-network |

## The two pages that block scripts

energymining.sa.gov.au returns HTTP 403 to automated downloads. The setup job skips them and leaves out their three
quotes (SA EV subsidies ended 1 Jan 2024; strata approval in SA; the RAA statewide network grant). To include them:

1. Open each link in your browser and **Print → Save as PDF**, using the file name in the table plus `.pdf`.
2. Upload: `databricks fs cp <file>.pdf dbfs:/Volumes/<catalog>/<prefix>bronze/raw_sources/policy_docs/`
3. Re-run the `policy_docs` task of the setup job (or the whole job).

## Optional: Genie One + Google Drive

Put the same files in a Google Drive folder (default name "Green Divide - EV and Solar Policy", bundle variable
`policy_folder`), connect Google Drive in Genie One, and use the `answer-with-policy` skill. Not available on
Databricks Free Edition.
