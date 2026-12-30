# Specialist CI

Pin both actions to one reviewed commit in Ryan Tools. Each owner controls its Python matrix, native libraries, fixtures, policy and trusted publishing environment. Use the wheel action only in the read-only build job after checking out the owner and selecting Python. It calls the owner's own version stamp on main pushes and preserves the wheel naming contract used by the publisher.

Use the runtime action after installation, dependency checks and the base smoke test. Pass the matrix Python version as a string. Each runtime produces JUnit reports with the slowest ten cases and explicit skip reasons in the job log. Windows 3.11 also records branch coverage of the installed specialist, including both isolated TUFLOW processes. Inspect uncovered branches in the changed engineering functions. No repository-wide coverage percentage blocks a release.

Reports live for 14 days and have names distinct from the wheel. The Windows 3.11 consumer probe runs last. The action needs no secrets or write permissions. Keep deployment, approval checks, upload authority and native application acceptance separate from both actions.

For a change to either shared action, run a specialist PR using the exact new commit before rolling out its pin. Recheck the main-only stamp and artifact name after merging a test-only change with the release skip marker.

## Pull request feedback

Use the optional `validation-first` input for space-separated paths relative to the specialist root.
Select quick, platform-independent validation modules from the regular owner suite. The shared
pytest plugin preserves order within each group and rejects missing paths. Keep the isolated
TUFLOW reader out of the list. On PRs it runs after the owner suite, in a separate process with
coverage appended on Windows 3.11. Push and manual runs retain the original reader-first order.
Every PR attempt stops each pytest invocation at its first failure. Matrix jobs remain independent.
