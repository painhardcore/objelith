---
title: Single sign-on (OpenID Connect)
---

objelith can trade an ID token from an OpenID Connect provider (Keycloak, Dex, Authentik,
Okta, Entra ID, Google, Auth0, Kubernetes service account tokens, ...) for temporary S3 keys.
It does so in two places:

- **STS `AssumeRoleWithWebIdentity`** on the S3 port, as AWS SDKs and the AWS CLI call it.
  Use this for workloads, such as pods with projected service account tokens.
- **"Sign in with single sign-on"** on the web console, through the authorization code flow
  with PKCE.

## Settings

Set them as environment variables, or on the console's Configuration page (or with
`objelith admin set <NAME> <value>`), where they apply at once on every node. A setting the
environment gives can't be changed there.

| Variable | Meaning |
|---|---|
| `OBJELITH_OIDC_ISSUER` | The provider's issuer URL, exactly as its tokens' `iss` names it. Setting it turns SSO on. objelith reads `<issuer>/.well-known/openid-configuration` when SSO is first used, and again after an hour, so a change at the provider needs no restart. If that fails, it goes on with what it read last. |
| `OBJELITH_OIDC_CLIENT_ID` | Required. Tokens must name it in `aud`. |
| `OBJELITH_OIDC_CLIENT_SECRET` | The client secret, for providers that require one in the code exchange. Leave it unset for a public client. In the Docker image, `OBJELITH_OIDC_CLIENT_SECRET_FILE` reads it from a file. |
| `OBJELITH_OIDC_CLAIM` | The claim that names IAM policies. Default `policy`. A string (comma-separated) or an array, such as a `groups` claim. |
| `OBJELITH_OIDC_POLICY` | Policies (comma-separated) for tokens whose claim names none of this server's policies. |
| `OBJELITH_OIDC_SCOPES` | Scopes the console asks for. Default `openid profile email`. Add the scope that puts your claim in the token, such as `groups`. |
| `OBJELITH_OIDC_REDIRECT_URI` | The console's callback URL as the browser sees it. Default: `<scheme>://<Host header>/_console/oidc/callback`. Set it behind a reverse proxy. |

Register `https://<console address>/_console/oidc/callback` as a redirect URI at the provider.

Start the sign-in with the button on the console's login page. The console refuses a session from
any other link, because such a link could sign you in to someone else's account.

## Policies

A session gets the IAM policies that its token's claim names, among those the server has. These
are the built-in `readonly`, `readwrite` and `writeonly`, plus those added with
`objelith admin policy-add`. If the claim names none, the session gets `OBJELITH_OIDC_POLICY`.
If that names none either, the token is refused.

For example, to map a `groups` claim, create a policy for each group whose members get access:

```sh
objelith admin policy-add analysts analysts.json
OBJELITH_OIDC_CLAIM=groups OBJELITH_OIDC_SCOPES="openid profile groups" ...
```

Sessions belong to the root account, as users with policies do. They cannot use the admin API.

## Temporary keys

Sessions last 1 hour by default (`DurationSeconds`, 900 to 43200 seconds). Console sessions last
12 hours. objelith stores no sessions. The session token carries the subject, the policy names
and the expiry, signed with a key derived from the root secret. As a result:

- Every node of a cluster accepts a session, provided that all nodes have the same root secret.
- Policy changes apply to sessions that are already open.
- A session cannot be revoked by itself. To revoke all sessions, change `OBJELITH_SECRET_KEY`.

## Workloads

With the AWS SDKs and CLI:

```sh
export AWS_ENDPOINT_URL=https://objelith.example:9000
export AWS_ROLE_ARN=arn:aws:iam::000000000000:role/any   # required by the SDKs, not read
export AWS_WEB_IDENTITY_TOKEN_FILE=/var/run/secrets/tokens/objelith
aws s3 ls
```

On Kubernetes, project a service account token whose audience is `OBJELITH_OIDC_CLIENT_ID`. Set
`OBJELITH_OIDC_ISSUER` to the cluster's service account issuer. objelith must be able to reach
that issuer's discovery document and JWKS. Service account tokens carry no policy claim, so
set `OBJELITH_OIDC_POLICY`.

Supported token signatures: RS256, RS384, RS512, PS256, PS384, PS512, ES256 and ES384.
