# CI/CD

## Flow

1. Create a branch from `main`: `git switch -c feature/<short-name>`
2. Commit, push, open a pull request into `main`.
3. `CI` runs lint and unit tests (check name `test`). `main` accepts a pull request only when it passes.
4. Merge. `Deploy to prod` runs the tests again, then `bundle validate`, `plan` and `deploy` for target `prod`.

The `prod` environment requires **manual approval**: after the tests, the deploy waits until a reviewer opens the
run under Actions and chooses **Review deployments → prod → Approve and deploy**. The planned changes appear only
after approval, in the "Show planned changes" step.

Deploying does not run the `f1_medallion` job.

## Secrets (GitHub environment `prod`)

`AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, `AZURE_TENANT_ID`: the Entra service principal that deploys.
The workspace host comes from `databricks.yml`. The client secret expires; renew it in Entra ID and GitHub.

## Prod from your own machine

The `prod` target has no CLI profile, so pass one: `databricks bundle plan -t prod -p RB_PROD`.
Deploy to prod only through the pipeline.
