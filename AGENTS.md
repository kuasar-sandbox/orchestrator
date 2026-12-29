# Code review guidance

## Release-managed Go dependencies

- For controller-generated Daily Preview alignment PRs (the CI App's `automation/align-go/` branches), review the exact selected component tags and commits against the release Go workspace. A selected Preview dependency uses its release core in `go.mod`, even before that Stable version exists publicly.
- Do not flag missing public `go.sum` entries solely for those Preview-selected internal dependencies. Their checksums are intentionally deferred until the corresponding Stable dependency is published and selected. This exception does not apply to arbitrary dependency edits, wrong source selections, or published Stable dependencies.
- Stable preparation requires published Stable upstream modules, authentic checksums and readonly Go qualification. Report mismatched versions, wrong source bindings, missing required Stable checksums or weakened verification normally. The aggregate controller still requires exact selection proof, normal PR CI, mergeability and resolved review discussions.

The release policy is maintained in the [platform release controller](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/release/go_dependency_alignment.py).
