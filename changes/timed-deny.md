---
bump: minor
---
`lane hold set <name> --deny <entry>[,<entry>...]` refuses tests on a machine with an owner, a reason and an end, in `holds.json`; the lane agent reports it beside its configured `deny` from the next claim on and stops at its end. While a refusal may be lost (an unreadable `holds.json`, a broken deny entry, more than 32 entries, or a queue without `ld_report_facts`) the agent claims no new test and says why.
