# Before public release

- [ ] Open the clean copy separately. Keep your current project and original PBIX private.
- [ ] Compare model SQL, source names, schema macro and dbt tests with the current Windows folder. Record the actual count of models and tests you ran.
- [ ] Confirm the source dataset, authors, tutorial references, permissions and asset licenses. Share only synthetic data. Remove any material you lack permission to redistribute.
- [ ] Keep Power BI project dependencies together. Review embedded rows, report filters, source details and visual text. Replace illustrative figures with actual verified measures or retain clear demo labels.
- [ ] Check for AWS access keys, personal emails, account IDs, .env, profiles, private keys and tokens in staged files, Git history and screenshots. Rotate exposed credentials. Check the staged list and review the diff before pushing.
- [ ] Record the exact scope of the test. Document demo vs live and manual vs automatic. Confirm SQL and Power BI under identical filters. Save evidence of merge and replay before claiming either ran in Snowflake.
- [ ] In a new private GitHub repository review README images, paths and a fresh clone. Make public only after approval. Follow the release section in the field guide.

## Suggested evidence table

| Run | Input | RAW count | Distinct order IDs | Delivered sales | New files logged | Validated | Desktop refreshed |
|---|---|---:|---:|---:|---:|---|---|
| Initial | Base only | | | | | | |
| Change | 103 and 104 | | | | | | |
| Replay | Same files | | | | | | |
