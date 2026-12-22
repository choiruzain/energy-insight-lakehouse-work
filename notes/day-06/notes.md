# Day 6 notes: Asset Bundle and CI/CD

**Proof:** the link to the green Actions run on `main` is added to the Day 6 Issue.

## What I built
- An Asset Bundle, `energy_insight`: `databricks.yml` plus one file for the `nem_quality` pipeline and one for the `nem_daily` Job. The workspace address and my email are not in any file.
- Bound the bundle to the pipeline and Job I built on Days 3 and 4, so a deploy updates them instead of making copies (`0 created, 2 changed`). The Job is still paused and still emails me on failure.
- Ran the Job through the bundle: `TERMINATED SUCCESS` in about 1.5 minutes.
- A `deploy` job in GitHub Actions. It runs only after `test` passes and only on `main`, signing in with a token stored as a GitHub secret.
- The first automatic deploy: test 1m 9s, deploy 10s, both green.

## What went wrong and how I fixed it
- The first deploy failed: `This job has multiple triggers configured via 'triggers'`. The Job made in the browser keeps its schedule as a list, so the file needed `triggers:` instead of `trigger:`.
- The first deploy also dropped the Job's performance setting, which wasn't in the file. Adding `performance_target: PERFORMANCE_OPTIMIZED` put it back.
- Databricks wouldn't generate a token with no scopes. Switching on **Auto-scope tokens** fixed it.

## What I learned
*(Write 3 to 5 sentences in your own words.)*

## Screenshots
![The run on main: test, then deploy, both green](green-run.jpg)

![nem_daily is now managed by the bundle and still paused](job-managed.jpg)

![The two GitHub secrets, names only](secrets.png)
