## Summary

<!-- What problem does this change solve, and how? -->

## Related issue

<!-- If CONTRIBUTING.md requires a proposal, wait for a maintainer to accept the design and scope before opening even a draft PR. Link the proposal and the acceptance decision here.
For other changes, use "Closes #123" or link the relevant issue when applicable. -->

## Validation

- [ ] I ran the relevant local/unit/race tests.
- [ ] I added or updated tests for changed behavior, or explained why none are needed.
- [ ] I updated documentation or configuration examples when applicable.
- [ ] This change contains no credentials, tokens, private keys, customer data, or unrelated generated files.

Commands and results:

```text

```

## Compatibility, risk, and rollback

<!-- Describe compatibility impact, operational risk, migrations, and rollback steps. -->

## Maintainer merge gate

- [ ] The change has completed code review.
- [ ] Review conversations are resolved.
- [ ] The current base SHA and reviewed pull request head SHA have been recorded.
- [ ] The integration commit has exactly two parents: the recorded base, then the recorded head.
- [ ] The current companion declaration from the central CI contract (or its absence) matches the
  admitted source set recorded below; any later body or companion change
  received fresh exact-head evidence.
- [ ] The exact-integration status defined in the [central CI contract](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/docs/ci.md) is `success` on that integration SHA.
- [ ] The exact-head status points to a completed, successful `pull_request_target` integration-test run.
- [ ] A final query confirmed that the base, head, and integration SHA are unchanged and the exact-head status still succeeds for the recorded run.
- [ ] The pull request will be squash merged manually; auto-merge is not used.

Base SHA:

```text

```

Reviewed head SHA:

```text

```

Integration SHA:

```text

```

Companion source set (`none`, or each `repository#PR` with
base/head/integration SHAs):

```text

```

Integration-test exact-head status / run URL:

```text

```

The central workflow revisions, when needed for audit, are available from the
run metadata's `referenced_workflows`; they are not a separate merge-gate field.
