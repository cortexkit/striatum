# Security

## Report a vulnerability

Report vulnerabilities privately. On this repository's **Security** tab, choose
[Report a vulnerability](https://github.com/cortexkit/striatum/security/advisories/new).
Do not open a public issue, pull request or discussion for an unpatched
vulnerability.

Include the version (`ck-striatum --version`), your operating system, the impact
and the shortest steps that show it. Remove account names, email addresses and
keys from logs and examples.

## What routing is trusted with

- **It never holds a password, key or token.** Routing reads from the Credential
  Vault which logins and keys exist, never their secrets. It returns an account's
  id to the program that asks; that program gets the secret from the vault under
  its own permission.
- **It stores who used what.** Its database holds account ids, model choices,
  usage readings and refusals, readable by your user account like the rest of
  CortexKit's data.
- **It decides what may cost money.** A language model with a price per use is
  chosen only when somebody names it or your settings allow it. Speech engines and
  short classification requests are exceptions, as the
  [documentation](docs/module/striatum.md) says. While the Spending Tracker runs,
  its limits are checked before such a run starts; if it doesn't answer, the run
  starts anyway.
- **Callers are identified by the CortexKit service.** Routing takes a caller's
  name, project and rights from what the service attests, not from the request.
- **A project's settings file can change little.** It may choose among the runners
  you already have and set the speed of a task's requests. It can't add a runner,
  a model or an account, and it can't loosen a rule for paid use.

A bug that breaks one of these statements is a vulnerability. Routing doesn't
defend against another program that runs under your own user account.
